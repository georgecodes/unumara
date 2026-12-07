package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"unumara/internal/chat"
	"unumara/internal/hlc"
)

// roomColumns is the select list every room read uses, in the order scanRooms
// expects.
const roomColumns = `room_id, name, topic, state, created_by, created_at, updated, purged`

// CreateRoom makes a room on this node and returns it.
//
// The id is derived from the name, so two nodes that independently create a
// room of the same name create one room rather than two that can never
// reconcile. A name already in use on this node is refused, which keeps an
// operator from ending up with two identical entries of their own making; a
// name a peer happens to be using is not our business and is not checked.
// A deleted room does not hold its name: deletion is meant to make room for
// something else, and a tombstone that could never be reused would make the
// obvious name of the obvious room unusable forever.
func (s *Store) CreateRoom(ctx context.Context, name, topic, createdBy string, stamp hlc.Stamp) (chat.Room, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return chat.Room{}, err
	}
	defer tx.Rollback()

	var n int
	if err := tx.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM rooms WHERE name = ? COLLATE NOCASE AND state <> ?`,
		name, string(chat.RoomDeleted)).Scan(&n); err != nil {
		return chat.Room{}, err
	}
	if n > 0 {
		return chat.Room{}, ErrRoomExists
	}

	r := chat.Room{
		ID:        RoomID(name),
		Name:      name,
		Topic:     topic,
		State:     chat.RoomOpen,
		CreatedBy: createdBy,
		CreatedAt: stamp.Time(),
		Updated:   stamp,
	}
	// A room of this id may already exist under a different name, if somebody
	// renamed one and then recreated the original, or as a tombstone, if the
	// room was deleted and is now wanted again. Settle it the same way
	// replication would rather than fail: the fresh stamp wins everywhere.
	//
	// The one thing the old record keeps is its purge boundary. The id is the
	// name, so the recreated room is the old room's id reborn, and the
	// boundary is what stops the old transcript being reborn with it: here,
	// where the rows are already empty, and on a node that never saw the
	// deletion and will purge when this record reaches it. A boundary that
	// was dropped on recreation would make the room come back full on every
	// such node, which is exactly the complaint deletion is meant to answer.
	var purged string
	err = tx.QueryRowContext(ctx, `SELECT purged FROM rooms WHERE room_id = ?`, r.ID).Scan(&purged)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return chat.Room{}, err
	}
	r.Purged, _ = hlc.ParseStamp(purged)
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO rooms (room_id, name, topic, state, created_by, created_at, updated, purged)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(room_id) DO UPDATE SET
			name = excluded.name, topic = excluded.topic, state = excluded.state,
			created_by = excluded.created_by, updated = excluded.updated`,
		r.ID, r.Name, r.Topic, string(r.State), r.CreatedBy,
		r.CreatedAt.UnixMilli(), r.Updated.String(), stampText(r.Purged)); err != nil {
		return chat.Room{}, err
	}
	return r, tx.Commit()
}

// UpsertRoom applies a room record replicated from another node. Room metadata
// is the one piece of state more than one node may write, so it settles by
// last-writer-wins on the record's own stamp: deterministic, and identical on
// every replica regardless of arrival order. It reports whether anything
// changed.
//
// The purge boundary is the exception to last-writer-wins: it is merged by
// taking the later of the two, whichever record wins. A record that loses on
// its stamp can still carry a boundary we lack — a rename made on a build that
// has no column for the boundary beats the tombstone's stamp and arrives
// without one, say — and a destroyed transcript must not come back by way of
// an edit. Whenever the boundary advances, the messages it covers are purged
// in the same transaction.
func (s *Store) UpsertRoom(ctx context.Context, r chat.Room) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var storedUpdated, storedPurged string
	err = tx.QueryRowContext(ctx, `SELECT updated, purged FROM rooms WHERE room_id = ?`, r.ID).
		Scan(&storedUpdated, &storedPurged)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO rooms (room_id, name, topic, state, created_by, created_at, updated, purged)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			r.ID, r.Name, r.Topic, string(r.State), r.CreatedBy,
			r.CreatedAt.UnixMilli(), r.Updated.String(), stampText(r.Purged)); err != nil {
			return false, err
		}
		// Messages for a room can be held before its record is: a live
		// stream delivers in event order, not in the rooms-first order a
		// catch-up batch uses.
		if !r.Purged.IsZero() {
			if _, err := purgeMessages(ctx, tx, r.ID, r.Purged); err != nil {
				return false, err
			}
		}
		return true, tx.Commit()
	case err != nil:
		return false, err
	}

	stored, err := hlc.ParseStamp(storedUpdated)
	if err != nil {
		// A record we cannot read the stamp of is one we should let the
		// incoming copy replace.
		stored = hlc.Stamp{}
	}
	purged, _ := hlc.ParseStamp(storedPurged)
	advanced := purged.Before(r.Purged)
	if advanced {
		purged = r.Purged
	}

	switch {
	case stored.Before(r.Updated):
		if _, err := tx.ExecContext(ctx, `
			UPDATE rooms SET name = ?, topic = ?, state = ?, created_by = ?, updated = ?, purged = ?
			WHERE room_id = ?`,
			r.Name, r.Topic, string(r.State), r.CreatedBy, r.Updated.String(),
			stampText(purged), r.ID); err != nil {
			return false, err
		}
	case advanced:
		if _, err := tx.ExecContext(ctx, `UPDATE rooms SET purged = ? WHERE room_id = ?`,
			stampText(purged), r.ID); err != nil {
			return false, err
		}
	default:
		return false, tx.Commit()
	}
	if advanced {
		if _, err := purgeMessages(ctx, tx, r.ID, purged); err != nil {
			return false, err
		}
	}
	return true, tx.Commit()
}

// DeleteRoom tombstones a room and destroys its transcript, in one transaction,
// returning the tombstone and how many messages were emptied.
//
// Destroyed means emptied, not removed. A message's (node, seq) is a slot in
// its origin's stream, and catch-up walks each stream by a single contiguous
// watermark that assumes no gaps, so a removed row would be a hole that a peer
// asked for forever (see Range and advanceStream). Each row keeps its identity
// and its stamp and loses everything else: its kind becomes purged, which every
// room read skips, and its text, author, mentions and recipient are blanked.
//
// The stamp of the deletion is recorded on the room as its purge boundary.
// That record replicates like any other room change and is carried forward by
// a recreation, and it is what makes every other replica do the same whenever
// it hears of it — a node offline for the deletion, a node that only ever sees
// the recreated room — and what empties a message that one of them still
// holds in full before it is stored here (see InsertRemote). Rows stamped
// after the boundary are untouched: they were posted on a node that had not
// yet heard of the deletion, and they stay unreadable until the room is
// recreated.
func (s *Store) DeleteRoom(ctx context.Context, id string, stamp hlc.Stamp) (chat.Room, int64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return chat.Room{}, 0, err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `SELECT `+roomColumns+` FROM rooms WHERE room_id = ?`, id)
	if err != nil {
		return chat.Room{}, 0, err
	}
	found, err := scanRooms(rows)
	rows.Close()
	if err != nil {
		return chat.Room{}, 0, err
	}
	if len(found) == 0 {
		return chat.Room{}, 0, ErrNotFound
	}
	r := found[0]
	r.State = chat.RoomDeleted
	r.Updated = stamp
	// The clock issued this stamp after observing every stamp this node holds,
	// so it is later than the boundary already stored, if there is one.
	r.Purged = stamp
	if _, err := tx.ExecContext(ctx, `
		UPDATE rooms SET state = ?, updated = ?, purged = ? WHERE room_id = ?`,
		string(r.State), r.Updated.String(), stampText(r.Purged), r.ID); err != nil {
		return chat.Room{}, 0, err
	}
	n, err := purgeMessages(ctx, tx, r.ID, r.Purged)
	if err != nil {
		return chat.Room{}, 0, err
	}
	return r, n, tx.Commit()
}

// stampText is how a stamp that may be unset is stored: the empty string, so
// that an older row and a never-set field read the same way, rather than the
// "0.0." the zero stamp's String produces.
func stampText(s hlc.Stamp) string {
	if s.IsZero() {
		return ""
	}
	return s.String()
}

// Room returns one room by id, tombstones included: a caller replicating state
// needs to see a deletion, and a caller resolving an id needs to tell
// "deleted" from "never existed". room.Service hides tombstones from
// everything else.
func (s *Store) Room(ctx context.Context, id string) (chat.Room, error) {
	return s.room(ctx, `WHERE room_id = ?`, id)
}

// RoomByName returns one live room by name, compared case-insensitively. A
// deleted room no longer answers to its name, which is what lets the name be
// used again.
func (s *Store) RoomByName(ctx context.Context, name string) (chat.Room, error) {
	return s.room(ctx, `WHERE name = ? COLLATE NOCASE AND state <> '`+string(chat.RoomDeleted)+`'`, name)
}

func (s *Store) room(ctx context.Context, where string, arg any) (chat.Room, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+roomColumns+` FROM rooms `+where, arg)
	if err != nil {
		return chat.Room{}, err
	}
	defer rows.Close()
	rooms, err := scanRooms(rows)
	if err != nil {
		return chat.Room{}, err
	}
	if len(rooms) == 0 {
		return chat.Room{}, ErrNotFound
	}
	return rooms[0], nil
}

// Rooms lists every live room this replica holds, newest first. Tombstones are
// hidden.
func (s *Store) Rooms(ctx context.Context) ([]chat.Room, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+roomColumns+` FROM rooms
		WHERE state <> ?
		ORDER BY created_at DESC, room_id`, string(chat.RoomDeleted))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanRooms(rows)
}

// RoomsAll lists every room record including tombstones, for replication. A
// deleted room that was simply left out of a greeting or a catch-up batch
// would be handed straight back by whichever peer still held it live.
func (s *Store) RoomsAll(ctx context.Context) ([]chat.Room, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+roomColumns+` FROM rooms
		ORDER BY created_at DESC, room_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanRooms(rows)
}

// SetRoomMeta updates a room's mutable metadata and stamps the change. Passing
// the zero value for name or topic leaves it alone; state must be valid.
func (s *Store) SetRoomMeta(ctx context.Context, id, name, topic string, state chat.RoomState, stamp hlc.Stamp) (chat.Room, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return chat.Room{}, err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `SELECT `+roomColumns+` FROM rooms WHERE room_id = ?`, id)
	if err != nil {
		return chat.Room{}, err
	}
	found, err := scanRooms(rows)
	rows.Close()
	if err != nil {
		return chat.Room{}, err
	}
	if len(found) == 0 {
		return chat.Room{}, ErrNotFound
	}
	r := found[0]
	if name != "" && !strings.EqualFold(name, r.Name) {
		var n int
		if err := tx.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM rooms WHERE name = ? COLLATE NOCASE AND room_id <> ? AND state <> ?`,
			name, id, string(chat.RoomDeleted)).Scan(&n); err != nil {
			return chat.Room{}, err
		}
		if n > 0 {
			return chat.Room{}, ErrRoomExists
		}
	}
	if name != "" {
		r.Name = name
	}
	if topic != "" {
		r.Topic = topic
	}
	if state != "" {
		r.State = state
	}
	r.Updated = stamp

	if _, err := tx.ExecContext(ctx, `
		UPDATE rooms SET name = ?, topic = ?, state = ?, updated = ? WHERE room_id = ?`,
		r.Name, r.Topic, string(r.State), r.Updated.String(), r.ID); err != nil {
		return chat.Room{}, err
	}
	return r, tx.Commit()
}

func scanRooms(rows *sql.Rows) ([]chat.Room, error) {
	out := []chat.Room{}
	for rows.Next() {
		var r chat.Room
		var state, updated, purged string
		var createdAt int64
		if err := rows.Scan(&r.ID, &r.Name, &r.Topic, &state, &r.CreatedBy, &createdAt, &updated, &purged); err != nil {
			return nil, err
		}
		r.State = chat.RoomState(state)
		r.CreatedAt = time.UnixMilli(createdAt)
		r.Updated, _ = hlc.ParseStamp(updated)
		r.Purged, _ = hlc.ParseStamp(purged)
		out = append(out, r)
	}
	return out, rows.Err()
}

// UpsertNode records what is known about a node in the cluster. Like rooms it
// settles by last-writer-wins on the stamp, but unlike rooms a node is the only
// author of its own record, so the rule only ever discards a stale copy that
// arrived late by a longer path.
func (s *Store) UpsertNode(ctx context.Context, n chat.Node) (bool, error) {
	models, err := json.Marshal(nonNil(n.Models))
	if err != nil {
		return false, err
	}
	loaded, err := json.Marshal(nonNil(n.Loaded))
	if err != nil {
		return false, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var storedUpdated string
	err = tx.QueryRowContext(ctx, `SELECT updated FROM nodes WHERE node_id = ?`, n.ID).Scan(&storedUpdated)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if err == nil {
		stored, perr := hlc.ParseStamp(storedUpdated)
		if perr == nil && !stored.Before(n.Updated) {
			// Still worth recording that we heard from it just now.
			if _, err := tx.ExecContext(ctx,
				`UPDATE nodes SET last_seen = ? WHERE node_id = ?`,
				n.LastSeen.UnixMilli(), n.ID); err != nil {
				return false, err
			}
			return false, tx.Commit()
		}
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO nodes (node_id, name, addr, models, loaded, context_size, last_seen, updated, schema_version, build_version)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(node_id) DO UPDATE SET
			name = excluded.name, addr = excluded.addr, models = excluded.models,
			loaded = excluded.loaded, context_size = excluded.context_size,
			last_seen = excluded.last_seen, updated = excluded.updated,
			schema_version = excluded.schema_version, build_version = excluded.build_version`,
		n.ID, n.Name, n.Addr, string(models), string(loaded), n.ContextSize, n.LastSeen.UnixMilli(), n.Updated.String(),
		n.Schema, n.Version); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

// nodeColumns is the SELECT list every node read shares, so the two readers
// cannot drift apart in what they decode.
const nodeColumns = `node_id, name, addr, models, loaded, context_size, last_seen, updated, schema_version, build_version`

// Nodes lists the cluster as this replica understands it, by name.
func (s *Store) Nodes(ctx context.Context) ([]chat.Node, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+nodeColumns+` FROM nodes ORDER BY name COLLATE NOCASE, node_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []chat.Node{}
	for rows.Next() {
		n, err := scanNode(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

// Node reads one node's record. ErrNotFound when this replica has never
// heard of it, which for the node's own id means it has not published itself
// yet.
func (s *Store) Node(ctx context.Context, id string) (chat.Node, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+nodeColumns+` FROM nodes WHERE node_id = ?`, id)
	if err != nil {
		return chat.Node{}, err
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return chat.Node{}, err
		}
		return chat.Node{}, ErrNotFound
	}
	return scanNode(rows)
}

// scanNode decodes one row of nodeColumns.
func scanNode(rows *sql.Rows) (chat.Node, error) {
	var n chat.Node
	var models, loaded, updated string
	var lastSeen int64
	if err := rows.Scan(&n.ID, &n.Name, &n.Addr, &models, &loaded, &n.ContextSize, &lastSeen, &updated,
		&n.Schema, &n.Version); err != nil {
		return chat.Node{}, err
	}
	if err := json.Unmarshal([]byte(models), &n.Models); err != nil || n.Models == nil {
		n.Models = []string{}
	}
	if err := json.Unmarshal([]byte(loaded), &n.Loaded); err != nil || n.Loaded == nil {
		n.Loaded = []string{}
	}
	n.LastSeen = time.UnixMilli(lastSeen)
	n.Updated, _ = hlc.ParseStamp(updated)
	return n, nil
}

// NodeNames maps node ids to names, for qualifying colliding participant
// names.
func (s *Store) NodeNames(ctx context.Context) (map[string]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT node_id, name FROM nodes`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := map[string]string{}
	for rows.Next() {
		var id, name string
		if err := rows.Scan(&id, &name); err != nil {
			return nil, err
		}
		out[id] = name
	}
	return out, rows.Err()
}

// isUniqueViolation reports whether err is a sqlite uniqueness failure. The
// driver does not export a typed error for it, so the message is all there is
// to go on.
func isUniqueViolation(err error) bool {
	return err != nil && strings.Contains(err.Error(), "UNIQUE constraint failed")
}
