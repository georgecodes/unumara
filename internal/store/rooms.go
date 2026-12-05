package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"chatagents/internal/chat"
	"chatagents/internal/hlc"
)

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
	// Because the id is the name, a recreated room is the old room reborn,
	// transcript included — see Service.DeleteRoom for why the log is kept.
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO rooms (room_id, name, topic, state, created_by, created_at, updated)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(room_id) DO UPDATE SET
			name = excluded.name, topic = excluded.topic, state = excluded.state,
			created_by = excluded.created_by, updated = excluded.updated`,
		r.ID, r.Name, r.Topic, string(r.State), r.CreatedBy,
		r.CreatedAt.UnixMilli(), r.Updated.String()); err != nil {
		return chat.Room{}, err
	}
	return r, tx.Commit()
}

// UpsertRoom applies a room record replicated from another node. Room metadata
// is the one piece of state more than one node may write, so it settles by
// last-writer-wins on the record's own stamp: deterministic, and identical on
// every replica regardless of arrival order. It reports whether anything
// changed.
func (s *Store) UpsertRoom(ctx context.Context, r chat.Room) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var storedUpdated string
	err = tx.QueryRowContext(ctx, `SELECT updated FROM rooms WHERE room_id = ?`, r.ID).Scan(&storedUpdated)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO rooms (room_id, name, topic, state, created_by, created_at, updated)
			VALUES (?, ?, ?, ?, ?, ?, ?)`,
			r.ID, r.Name, r.Topic, string(r.State), r.CreatedBy,
			r.CreatedAt.UnixMilli(), r.Updated.String()); err != nil {
			return false, err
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
	if !stored.Before(r.Updated) {
		return false, tx.Commit()
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE rooms SET name = ?, topic = ?, state = ?, created_by = ?, updated = ?
		WHERE room_id = ?`,
		r.Name, r.Topic, string(r.State), r.CreatedBy, r.Updated.String(), r.ID); err != nil {
		return false, err
	}
	return true, tx.Commit()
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
	rows, err := s.db.QueryContext(ctx, `
		SELECT room_id, name, topic, state, created_by, created_at, updated FROM rooms `+where, arg)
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
		SELECT room_id, name, topic, state, created_by, created_at, updated FROM rooms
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
		SELECT room_id, name, topic, state, created_by, created_at, updated FROM rooms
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

	rows, err := tx.QueryContext(ctx, `
		SELECT room_id, name, topic, state, created_by, created_at, updated FROM rooms WHERE room_id = ?`, id)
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
		var state, updated string
		var createdAt int64
		if err := rows.Scan(&r.ID, &r.Name, &r.Topic, &state, &r.CreatedBy, &createdAt, &updated); err != nil {
			return nil, err
		}
		r.State = chat.RoomState(state)
		r.CreatedAt = time.UnixMilli(createdAt)
		r.Updated, _ = hlc.ParseStamp(updated)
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
		INSERT INTO nodes (node_id, name, addr, models, loaded, last_seen, updated, schema_version, build_version)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(node_id) DO UPDATE SET
			name = excluded.name, addr = excluded.addr, models = excluded.models,
			loaded = excluded.loaded,
			last_seen = excluded.last_seen, updated = excluded.updated,
			schema_version = excluded.schema_version, build_version = excluded.build_version`,
		n.ID, n.Name, n.Addr, string(models), string(loaded), n.LastSeen.UnixMilli(), n.Updated.String(),
		n.Schema, n.Version); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

// Nodes lists the cluster as this replica understands it, by name.
func (s *Store) Nodes(ctx context.Context) ([]chat.Node, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT node_id, name, addr, models, loaded, last_seen, updated, schema_version, build_version
		FROM nodes
		ORDER BY name COLLATE NOCASE, node_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []chat.Node{}
	for rows.Next() {
		var n chat.Node
		var models, loaded, updated string
		var lastSeen int64
		if err := rows.Scan(&n.ID, &n.Name, &n.Addr, &models, &loaded, &lastSeen, &updated,
			&n.Schema, &n.Version); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(models), &n.Models); err != nil || n.Models == nil {
			n.Models = []string{}
		}
		if err := json.Unmarshal([]byte(loaded), &n.Loaded); err != nil || n.Loaded == nil {
			n.Loaded = []string{}
		}
		n.LastSeen = time.UnixMilli(lastSeen)
		n.Updated, _ = hlc.ParseStamp(updated)
		out = append(out, n)
	}
	return out, rows.Err()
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
