package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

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
	if err := insertMessage(ctx, tx, m); err != nil {
		return chat.Message{}, err
	}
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
func (s *Store) InsertRemote(ctx context.Context, m chat.Message) (bool, error) {
	if m.Node == "" || m.Seq <= 0 {
		return false, fmt.Errorf("store: insert: message has no identity (node %q seq %d)", m.Node, m.Seq)
	}
	if m.Stamp.Node != m.Node {
		return false, fmt.Errorf("store: insert: stamp is from node %q, message from %q",
			m.Stamp.Node, m.Node)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	mentions, err := json.Marshal(nonNil(m.Mentions))
	if err != nil {
		return false, err
	}
	res, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO messages
			(node_id, seq, room_id, wall, logical, kind, author, author_kind, agent_id, text, mentions, recipient)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		m.Node, m.Seq, m.Room, m.Stamp.Wall, m.Stamp.Logical, string(m.Kind),
		m.Author, string(m.AuthorKind), m.AgentID, m.Text, string(mentions), m.Recipient)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if n == 0 {
		return false, tx.Commit()
	}
	if err := advanceStream(ctx, tx, m.Node, m.Seq); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

func insertMessage(ctx context.Context, tx *sql.Tx, m chat.Message) error {
	mentions, err := json.Marshal(nonNil(m.Mentions))
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO messages
			(node_id, seq, room_id, wall, logical, kind, author, author_kind, agent_id, text, mentions, recipient)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		m.Node, m.Seq, m.Room, m.Stamp.Wall, m.Stamp.Logical, string(m.Kind),
		m.Author, string(m.AuthorKind), m.AgentID, m.Text, string(mentions), m.Recipient)
	return err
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
		SELECT node_id, seq, room_id, wall, logical, kind, author, author_kind, agent_id, text, mentions, recipient
		FROM messages
		WHERE room_id = ?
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

// Range returns messages from one node's stream between two sequence numbers,
// inclusive of after+1 and up to limit rows. This is the replication read: a
// peer resuming a stream asks for everything after the watermark it holds.
func (s *Store) Range(ctx context.Context, node string, after int64, limit int) ([]chat.Message, error) {
	if limit <= 0 || limit > chat.PageSize {
		limit = chat.PageSize
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT node_id, seq, room_id, wall, logical, kind, author, author_kind, agent_id, text, mentions, recipient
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
		WHERE room_id = ?
		ORDER BY wall DESC, logical DESC, node_id DESC
		LIMIT 1`, roomID).Scan(&st.Wall, &st.Logical, &st.Node)
	if errors.Is(err, sql.ErrNoRows) {
		return hlc.Stamp{}, nil
	}
	return st, err
}

// CountMessages returns how many messages a room holds.
func (s *Store) CountMessages(ctx context.Context, roomID string) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM messages WHERE room_id = ?`, roomID).Scan(&n)
	return n, err
}

func scanMessages(rows *sql.Rows) ([]chat.Message, error) {
	out := []chat.Message{}
	for rows.Next() {
		var m chat.Message
		var kind, authorKind, mentions string
		if err := rows.Scan(&m.Node, &m.Seq, &m.Room, &m.Stamp.Wall, &m.Stamp.Logical,
			&kind, &m.Author, &authorKind, &m.AgentID, &m.Text, &mentions, &m.Recipient); err != nil {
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
