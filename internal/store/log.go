package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"chatagents/internal/chat"
	"chatagents/internal/hlc"
)

// AppendLocal writes a message this node is authoring, assigning it the next
// sequence number in this node's stream. The caller supplies the stamp, which
// must have been issued by this node's clock.
func (s *Store) AppendLocal(ctx context.Context, m chat.Message) (chat.Message, error) {
	if m.Node == "" {
		return chat.Message{}, errors.New("store: append: message has no node")
	}
	if m.Stamp.Node != m.Node {
		return chat.Message{}, fmt.Errorf("store: append: stamp is from node %q, message from %q",
			m.Stamp.Node, m.Node)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return chat.Message{}, err
	}
	defer tx.Rollback()

	// Holding the sequence read and the insert in one transaction is what
	// makes a node's own stream gapless, which in turn is what lets a peer
	// resume from a single number.
	if err := tx.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(seq), 0) + 1 FROM messages WHERE node_id = ?`, m.Node).
		Scan(&m.Seq); err != nil {
		return chat.Message{}, err
	}
	arrived, err := insertMessage(ctx, tx, m)
	if err != nil {
		return chat.Message{}, err
	}
	m.Arrived = arrived
	if err := advanceStream(ctx, tx, m.Node, m.Seq); err != nil {
		return chat.Message{}, err
	}
	if err := tx.Commit(); err != nil {
		return chat.Message{}, err
	}
	return m, nil
}

// InsertRemote stores a message replicated from another node. It reports
// whether the message was new; re-delivery of one already held is not an error,
// which is what lets peers forward each other's traffic freely.
func (s *Store) InsertRemote(ctx context.Context, m chat.Message) (bool, int64, error) {
	if m.Node == "" || m.Seq <= 0 {
		return false, 0, fmt.Errorf("store: insert: message has no identity (node %q seq %d)", m.Node, m.Seq)
	}
	if m.Stamp.Node != m.Node {
		return false, 0, fmt.Errorf("store: insert: stamp is from node %q, message from %q",
			m.Stamp.Node, m.Node)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, 0, err
	}
	defer tx.Rollback()

	// A message from behind its room's purge boundary is stored empty. The
	// peer offering it still holds it in full — it was offline for the
	// deletion, or runs a build that does not purge — and taking its content
	// would let that one laggard bring a destroyed transcript back a message
	// at a time. The row is stored all the same: its slot in the stream is
	// still needed, and the boundary is deterministic, so every replica
	// empties exactly the same rows whatever order things arrive in.
	var purged string
	err = tx.QueryRowContext(ctx, `SELECT purged FROM rooms WHERE room_id = ?`, m.Room).Scan(&purged)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, 0, err
	}
	if boundary, _ := hlc.ParseStamp(purged); m.Stamp.Before(boundary) {
		m = emptied(m)
	}

	arrived, err := insertMessageMaybe(ctx, tx, m, true)
	if err != nil {
		return false, 0, err
	}
	if arrived == 0 {
		return false, 0, tx.Commit() // already held
	}
	if err := advanceStream(ctx, tx, m.Node, m.Seq); err != nil {
		return false, 0, err
	}
	return true, arrived, tx.Commit()
}

// emptied is a message with its content destroyed: identity, room and stamp
// kept, everything that was said or implied about who said it gone. It is the
// in-memory twin of purgeMessages and the two must agree.
func emptied(m chat.Message) chat.Message {
	return chat.Message{
		Node: m.Node, Seq: m.Seq, Room: m.Room, Stamp: m.Stamp,
		Kind: chat.KindPurged, AuthorKind: chat.AuthorSystem, Mentions: []string{},
		Arrived: m.Arrived,
	}
}

// purgeMessages empties every message in a room stamped before the boundary,
// as emptied does, and returns how many it changed. Rows already purged are
// left alone, so applying the same boundary twice costs a scan and nothing
// else. The caller is DeleteRoom or UpsertRoom; the boundary is the room's.
func purgeMessages(ctx context.Context, tx *sql.Tx, roomID string, before hlc.Stamp) (int64, error) {
	res, err := tx.ExecContext(ctx, `
		UPDATE messages
		SET kind = ?, author = '', author_kind = ?, agent_id = '', text = '', mentions = '[]', recipient = ''
		WHERE room_id = ? AND kind <> ?
		  AND (wall < ?
		   OR (wall = ? AND (logical < ?
		   OR (logical = ? AND node_id < ?))))`,
		string(chat.KindPurged), string(chat.AuthorSystem), roomID, string(chat.KindPurged),
		before.Wall, before.Wall, before.Logical, before.Logical, before.Node)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// notPurged is the predicate every read of a room's transcript carries. A
// purged row is a slot in a stream, not a message, and only replication —
// Range, and the stream watermarks — should ever see one.
var notPurged = `kind <> '` + string(chat.KindPurged) + `'`

// insertMessage writes a message and returns the arrival number it was given.
// Passing ignoreDuplicate makes re-delivery a no-op rather than an error, which
// is what replication needs; it returns 0 when nothing was written.
func insertMessage(ctx context.Context, tx *sql.Tx, m chat.Message) (int64, error) {
	return insertMessageMaybe(ctx, tx, m, false)
}

func insertMessageMaybe(ctx context.Context, tx *sql.Tx, m chat.Message, ignoreDuplicate bool) (int64, error) {
	mentions, err := json.Marshal(nonNil(m.Mentions))
	if err != nil {
		return 0, err
	}
	// The arrival counter is read and written inside the caller's transaction,
	// so concurrent inserts cannot be handed the same number.
	var arrived int64
	if err := tx.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(arrived), 0) + 1 FROM messages`).Scan(&arrived); err != nil {
		return 0, err
	}
	verb := "INSERT INTO"
	if ignoreDuplicate {
		verb = "INSERT OR IGNORE INTO"
	}
	res, err := tx.ExecContext(ctx, verb+` messages
			(node_id, seq, room_id, wall, logical, kind, author, author_kind, agent_id, text, mentions, recipient, arrived)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		m.Node, m.Seq, m.Room, m.Stamp.Wall, m.Stamp.Logical, string(m.Kind),
		m.Author, string(m.AuthorKind), m.AgentID, m.Text, string(mentions), m.Recipient, arrived)
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	if n == 0 {
		return 0, nil
	}
	return arrived, nil
}

// Stream is a node's replication progress as held by this replica.
type Stream struct {
	// Contiguous is the highest sequence number with no gap beneath it. A
	// peer asked to resume from here will re-send nothing already held and
	// skip nothing missing.
	Contiguous int64 `json:"contiguous"`
	// Highest is the furthest sequence number held. It exceeds Contiguous
	// exactly while there is a hole waiting to be filled.
	Highest int64 `json:"highest"`
}

// advanceStream records that (node, seq) is now held, extending the contiguous
// watermark over any gap that earlier out-of-order arrivals have since filled.
func advanceStream(ctx context.Context, tx *sql.Tx, node string, seq int64) error {
	var st Stream
	err := tx.QueryRowContext(ctx,
		`SELECT contiguous, highest FROM streams WHERE node_id = ?`, node).
		Scan(&st.Contiguous, &st.Highest)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	st.Highest = max(st.Highest, seq)
	if seq == st.Contiguous+1 {
		st.Contiguous = seq
		for st.Contiguous < st.Highest {
			var n int
			if err := tx.QueryRowContext(ctx,
				`SELECT COUNT(*) FROM messages WHERE node_id = ? AND seq = ?`,
				node, st.Contiguous+1).Scan(&n); err != nil {
				return err
			}
			if n == 0 {
				break
			}
			st.Contiguous++
		}
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO streams (node_id, contiguous, highest) VALUES (?, ?, ?)
		ON CONFLICT(node_id) DO UPDATE SET
			contiguous = excluded.contiguous,
			highest    = excluded.highest`,
		node, st.Contiguous, st.Highest)
	return err
}

// Streams returns this replica's progress against every origin it has seen.
// It is what a node sends a peer on connecting so the peer knows where to
// resume each stream from.
func (s *Store) Streams(ctx context.Context) (map[string]Stream, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT node_id, contiguous, highest FROM streams`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := map[string]Stream{}
	for rows.Next() {
		var node string
		var st Stream
		if err := rows.Scan(&node, &st.Contiguous, &st.Highest); err != nil {
			return nil, err
		}
		out[node] = st
	}
	return out, rows.Err()
}

// Messages returns up to limit messages in a room ordered after the given
// cursor. Pass the zero stamp to read from the beginning.
func (s *Store) Messages(ctx context.Context, roomID string, after hlc.Stamp, limit int) ([]chat.Message, error) {
	if limit <= 0 || limit > chat.PageSize {
		limit = chat.PageSize
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT node_id, seq, room_id, wall, logical, kind, author, author_kind, agent_id, text, mentions, recipient, arrived
		FROM messages
		WHERE room_id = ? AND `+notPurged+`
		  AND (wall > ?
		   OR (wall = ? AND (logical > ?
		   OR (logical = ? AND node_id > ?))))
		ORDER BY wall, logical, node_id
		LIMIT ?`,
		roomID, after.Wall, after.Wall, after.Logical, after.Logical, after.Node, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMessages(rows)
}

// MessagesBefore returns up to limit messages in a room that sort before the
// given cursor, the newest of them, in transcript order. Pass the zero stamp to
// read from the end: that is how a client opens a room, taking the latest page
// first and walking back with the oldest stamp it holds as the next cursor.
//
// It walks messages_in_order backwards, so it costs the same as Messages
// however long the room is. The rows are returned ascending because every
// reader of a page sorts by stamp, and handing them one direction keeps the
// API to a single contract.
func (s *Store) MessagesBefore(ctx context.Context, roomID string, before hlc.Stamp, limit int) ([]chat.Message, error) {
	if limit <= 0 || limit > chat.PageSize {
		limit = chat.PageSize
	}
	// With no cursor the predicate falls away; a sentinel "greater than every
	// stamp" would do the same with a comparison that is easy to get wrong.
	rows, err := s.db.QueryContext(ctx, `
		SELECT node_id, seq, room_id, wall, logical, kind, author, author_kind, agent_id, text, mentions, recipient, arrived
		FROM messages
		WHERE room_id = ? AND `+notPurged+`
		  AND (? OR wall < ?
		   OR (wall = ? AND (logical < ?
		   OR (logical = ? AND node_id < ?))))
		ORDER BY wall DESC, logical DESC, node_id DESC
		LIMIT ?`,
		roomID, before.IsZero(), before.Wall, before.Wall, before.Logical, before.Logical, before.Node, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	msgs, err := scanMessages(rows)
	if err != nil {
		return nil, err
	}
	slices.Reverse(msgs)
	return msgs, nil
}

// Range returns messages from one node's stream between two sequence numbers,
// inclusive of after+1 and up to limit rows. This is the replication read: a
// peer resuming a stream asks for everything after the watermark it holds.
func (s *Store) Range(ctx context.Context, node string, after int64, limit int) ([]chat.Message, error) {
	if limit <= 0 || limit > chat.PageSize {
		limit = chat.PageSize
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT node_id, seq, room_id, wall, logical, kind, author, author_kind, agent_id, text, mentions, recipient, arrived
		FROM messages
		WHERE node_id = ? AND seq > ?
		ORDER BY seq
		LIMIT ?`, node, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMessages(rows)
}

// LatestCursor returns the position of the newest message in a room, which is
// where a client that only wants what happens next should start reading.
func (s *Store) LatestCursor(ctx context.Context, roomID string) (hlc.Stamp, error) {
	var st hlc.Stamp
	err := s.db.QueryRowContext(ctx, `
		SELECT wall, logical, node_id FROM messages
		WHERE room_id = ? AND `+notPurged+`
		ORDER BY wall DESC, logical DESC, node_id DESC
		LIMIT 1`, roomID).Scan(&st.Wall, &st.Logical, &st.Node)
	if errors.Is(err, sql.ErrNoRows) {
		return hlc.Stamp{}, nil
	}
	return st, err
}

// CountMessages returns how many messages a room holds. Purged rows are not
// messages and are not counted.
func (s *Store) CountMessages(ctx context.Context, roomID string) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM messages WHERE room_id = ? AND `+notPurged, roomID).Scan(&n)
	return n, err
}

func scanMessages(rows *sql.Rows) ([]chat.Message, error) {
	out := []chat.Message{}
	for rows.Next() {
		var m chat.Message
		var kind, authorKind, mentions string
		if err := rows.Scan(&m.Node, &m.Seq, &m.Room, &m.Stamp.Wall, &m.Stamp.Logical,
			&kind, &m.Author, &authorKind, &m.AgentID, &m.Text, &mentions, &m.Recipient,
			&m.Arrived); err != nil {
			return nil, err
		}
		m.Stamp.Node = m.Node
		m.Kind = chat.Kind(kind)
		m.AuthorKind = chat.AuthorKind(authorKind)
		if err := json.Unmarshal([]byte(mentions), &m.Mentions); err != nil || m.Mentions == nil {
			m.Mentions = []string{}
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// nonNil keeps JSON columns and API responses as [] rather than null.
func nonNil[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}

// MessagesByArrival returns messages in the order this replica received them,
// after the given arrival number.
//
// This is the live stream's read, and it differs from Messages in exactly the
// case that matters: a message replicated late carries an old stamp but a fresh
// arrival number, so it appears here for a reader that has already passed its
// stamp. Readers sort by stamp themselves, so the message still lands in the
// right place in the transcript.
func (s *Store) MessagesByArrival(ctx context.Context, roomID string, after int64, limit int) ([]chat.Message, error) {
	if limit <= 0 || limit > chat.PageSize {
		limit = chat.PageSize
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT node_id, seq, room_id, wall, logical, kind, author, author_kind, agent_id, text, mentions, recipient, arrived
		FROM messages
		WHERE room_id = ? AND arrived > ? AND `+notPurged+`
		ORDER BY arrived
		LIMIT ?`, roomID, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMessages(rows)
}

// LatestArrival returns the highest arrival number in a room, which is where a
// reader that wants only what happens next should resume from.
//
// Purged rows count here even though no read returns them. Purging changes
// a row in place and never its arrival number, so there is nothing to replay
// for one; counting them only makes the resume position at least as high as
// anything the reader could be shown, which is all the position is for.
func (s *Store) LatestArrival(ctx context.Context, roomID string) (int64, error) {
	var n sql.NullInt64
	err := s.db.QueryRowContext(ctx,
		`SELECT MAX(arrived) FROM messages WHERE room_id = ?`, roomID).Scan(&n)
	if err != nil {
		return 0, err
	}
	return n.Int64, nil
}
