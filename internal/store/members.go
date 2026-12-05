package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"chatagents/internal/chat"
)

// TouchParticipant records that someone is present in a room, inserting them
// or refreshing their last-seen time. Presence is replicated, so this is called
// both for local participants and for those learned from a peer.
//
// It reports whether the participant was absent beforehand — either never seen
// or lapsed past ttl — which is what distinguishes an arrival worth announcing
// from the steady drip of presence refreshes.
func (s *Store) TouchParticipant(ctx context.Context, roomID string, p chat.Participant, ttl time.Duration) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var lastSeen int64
	err = tx.QueryRowContext(ctx,
		`SELECT last_seen FROM participants WHERE room_id = ? AND node_id = ? AND name = ?`,
		roomID, p.Node, p.Name).Scan(&lastSeen)
	arrived := false
	switch {
	case errors.Is(err, sql.ErrNoRows):
		arrived = true
	case err != nil:
		return false, err
	default:
		arrived = s.now().Sub(time.UnixMilli(lastSeen)) >= ttl
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO participants (room_id, node_id, name, kind, agent_id, last_seen)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(room_id, node_id, name) DO UPDATE SET
			kind = excluded.kind,
			agent_id = excluded.agent_id,
			last_seen = max(participants.last_seen, excluded.last_seen)`,
		roomID, p.Node, p.Name, string(p.Kind), p.AgentID, p.LastSeen.UnixMilli()); err != nil {
		return false, err
	}
	return arrived, tx.Commit()
}

// RemoveParticipant drops someone from a room immediately, rather than waiting
// for their presence to lapse.
func (s *Store) RemoveParticipant(ctx context.Context, roomID, nodeID, name string) error {
	_, err := s.db.ExecContext(ctx,
		`DELETE FROM participants WHERE room_id = ? AND node_id = ? AND name = ?`,
		roomID, nodeID, name)
	return err
}

// Participants lists who has been seen in a room within ttl, ordered by name.
// Presence lapses rather than being revoked: a node that drops off the network
// takes its participants with it without needing to say goodbye.
func (s *Store) Participants(ctx context.Context, roomID string, ttl time.Duration) ([]chat.Participant, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT node_id, name, kind, agent_id, last_seen FROM participants
		WHERE room_id = ? AND last_seen > ?
		ORDER BY name COLLATE NOCASE, node_id`,
		roomID, s.now().Add(-ttl).UnixMilli())
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []chat.Participant{}
	for rows.Next() {
		var p chat.Participant
		var kind string
		var lastSeen int64
		if err := rows.Scan(&p.Node, &p.Name, &kind, &p.AgentID, &lastSeen); err != nil {
			return nil, err
		}
		p.Kind = chat.AuthorKind(kind)
		p.LastSeen = time.UnixMilli(lastSeen)
		out = append(out, p)
	}
	return out, rows.Err()
}

// RoomsWithParticipant lists the rooms a given participant is currently in.
func (s *Store) RoomsWithParticipant(ctx context.Context, nodeID, name string, ttl time.Duration) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT room_id FROM participants
		WHERE node_id = ? AND name = ? AND last_seen > ?`,
		nodeID, name, s.now().Add(-ttl).UnixMilli())
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// PruneParticipants deletes presence records older than ttl, which is
// housekeeping rather than correctness: Participants already filters by age.
func (s *Store) PruneParticipants(ctx context.Context, ttl time.Duration) (int64, error) {
	res, err := s.db.ExecContext(ctx,
		`DELETE FROM participants WHERE last_seen <= ?`, s.now().Add(-ttl).UnixMilli())
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// Session is a browser session on this node.
type Session struct {
	Token    string    `json:"token"`
	Name     string    `json:"name"`
	LastSeen time.Time `json:"last_seen"`
}

// CreateSession claims a display name on this node and returns a token for it.
//
// A name is taken only while its holder is active: without that, a name used
// once would be locked forever, since sessions outlive the browser tab that
// created them. The claim is node-local; another node may hold the same name,
// and the mention directory qualifies the two apart when they share a room.
func (s *Store) CreateSession(ctx context.Context, name string, ttl time.Duration) (Session, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Session{}, err
	}
	defer tx.Rollback()

	now := s.now()
	var lastSeen int64
	err = tx.QueryRowContext(ctx,
		`SELECT last_seen FROM sessions WHERE name = ? COLLATE NOCASE`, name).Scan(&lastSeen)
	switch {
	case err == nil:
		if now.Sub(time.UnixMilli(lastSeen)) < ttl {
			return Session{}, ErrNameTaken
		}
		// The previous holder has gone quiet; the name is free again.
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM sessions WHERE name = ? COLLATE NOCASE`, name); err != nil {
			return Session{}, err
		}
	case errors.Is(err, sql.ErrNoRows):
	default:
		return Session{}, err
	}

	token, err := NewToken()
	if err != nil {
		return Session{}, err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO sessions (token, name, created_at, last_seen) VALUES (?, ?, ?, ?)`,
		token, name, now.UnixMilli(), now.UnixMilli()); err != nil {
		if isUniqueViolation(err) {
			return Session{}, ErrNameTaken
		}
		return Session{}, err
	}
	return Session{Token: token, Name: name, LastSeen: now}, tx.Commit()
}

// TouchSession verifies a token is live and refreshes it, returning the
// session. An expired or unknown token gives ErrNotFound, which the API turns
// into a 401 so the client knows to join again.
func (s *Store) TouchSession(ctx context.Context, token string, ttl time.Duration) (Session, error) {
	if token == "" {
		return Session{}, ErrNotFound
	}
	now := s.now()
	res, err := s.db.ExecContext(ctx, `
		UPDATE sessions SET last_seen = ? WHERE token = ? AND last_seen > ?`,
		now.UnixMilli(), token, now.Add(-ttl).UnixMilli())
	if err != nil {
		return Session{}, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return Session{}, err
	}
	if n == 0 {
		return Session{}, ErrNotFound
	}
	var sess Session
	var lastSeen int64
	err = s.db.QueryRowContext(ctx,
		`SELECT token, name, last_seen FROM sessions WHERE token = ?`, token).
		Scan(&sess.Token, &sess.Name, &lastSeen)
	if err != nil {
		return Session{}, err
	}
	sess.LastSeen = time.UnixMilli(lastSeen)
	return sess, nil
}

// DeleteSession releases a session's name immediately.
func (s *Store) DeleteSession(ctx context.Context, token string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM sessions WHERE token = ?`, token)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// ReplacePresence sets exactly who a given node has present in a room,
// removing anyone it no longer lists. It reports whether the membership
// changed.
//
// Presence lapses by TTL on its own, which covers a node vanishing without
// warning. This is the other half: when a node is reachable and says who it
// has, its word is complete, so someone who has left stops showing at once
// instead of lingering for a TTL.
//
// "Changed" deliberately ignores last_seen. Presence is a set of who is here;
// last_seen is only the bookkeeping that lets it lapse. Treating a refreshed
// timestamp as a change would make every heartbeat a change worth announcing,
// and since announcing is what makes a peer apply it in turn, two nodes would
// trade presence updates forever.
func (s *Store) ReplacePresence(ctx context.Context, roomID, nodeID string, people []chat.Participant) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	// What we hold for this node, by name.
	type member struct{ kind, agentID string }
	held := map[string]member{}
	rows, err := tx.QueryContext(ctx,
		`SELECT name, kind, agent_id FROM participants WHERE room_id = ? AND node_id = ?`,
		roomID, nodeID)
	if err != nil {
		return false, err
	}
	for rows.Next() {
		var name string
		var m member
		if err := rows.Scan(&name, &m.kind, &m.agentID); err != nil {
			rows.Close()
			return false, err
		}
		held[name] = m
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return false, err
	}

	changed := false
	keep := make(map[string]bool, len(people))
	for _, p := range people {
		keep[p.Name] = true
		was, existed := held[p.Name]
		if !existed || was.kind != string(p.Kind) || was.agentID != p.AgentID {
			changed = true
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO participants (room_id, node_id, name, kind, agent_id, last_seen)
			VALUES (?, ?, ?, ?, ?, ?)
			ON CONFLICT(room_id, node_id, name) DO UPDATE SET
				kind = excluded.kind,
				agent_id = excluded.agent_id,
				last_seen = max(participants.last_seen, excluded.last_seen)`,
			roomID, nodeID, p.Name, string(p.Kind), p.AgentID, p.LastSeen.UnixMilli()); err != nil {
			return false, err
		}
	}
	for name := range held {
		if keep[name] {
			continue
		}
		changed = true
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM participants WHERE room_id = ? AND node_id = ? AND name = ?`,
			roomID, nodeID, name); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return changed, nil
}

// PresenceByNode returns the participants a single node has in a room, which
// is what that node replicates to its peers.
func (s *Store) PresenceByNode(ctx context.Context, roomID, nodeID string, ttl time.Duration) ([]chat.Participant, error) {
	all, err := s.Participants(ctx, roomID, ttl)
	if err != nil {
		return nil, err
	}
	out := []chat.Participant{}
	for _, p := range all {
		if p.Node == nodeID {
			out = append(out, p)
		}
	}
	return out, nil
}
