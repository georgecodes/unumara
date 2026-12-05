package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	_ "modernc.org/sqlite"
)

// ErrNameTaken is returned by Hello when the username belongs to an active user.
var ErrNameTaken = errors.New("username already in use")

// ErrUnauthorized is returned when a username/token pair is unknown or expired.
var ErrUnauthorized = errors.New("unknown username or invalid token")

// ErrEnded is returned when the chat has been ended and no longer accepts posts.
var ErrEnded = errors.New("the chat has ended")

// Message kinds.
const (
	KindChat   = "chat"   // an ordinary message written by Username
	KindAction = "action" // a system notice that Actor did something
	KindEnd    = "end"    // the final notice that Actor ended the chat
)

// Room is the state of the single chat room.
type Room struct {
	Ended   bool       `json:"ended"`
	EndedAt *time.Time `json:"ended_at,omitempty"`
	EndedBy string     `json:"ended_by,omitempty"`
	Reason  string     `json:"reason,omitempty"`
}

// SystemUser is the author of action messages. It cannot be claimed by hello.
const SystemUser = "system"

// Message is a single entry in the room: a chat line or an action notice.
type Message struct {
	ID        int64     `json:"id"`
	Kind      string    `json:"kind"`
	Username  string    `json:"username"`
	Text      string    `json:"text"`
	Actor     string    `json:"actor,omitempty"`
	Recipient string    `json:"recipient,omitempty"`
	Mentions  []string  `json:"mentions"`
	CreatedAt time.Time `json:"created_at"`
}

// Store persists users and messages in sqlite.
type Store struct {
	db *sql.DB
}

const schema = `
CREATE TABLE IF NOT EXISTS users (
	name      TEXT PRIMARY KEY COLLATE NOCASE,
	token     TEXT NOT NULL,
	joined_at INTEGER NOT NULL,
	last_seen INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS messages (
	id         INTEGER PRIMARY KEY AUTOINCREMENT,
	username   TEXT NOT NULL,
	text       TEXT NOT NULL,
	created_at INTEGER NOT NULL,
	mentions   TEXT NOT NULL DEFAULT '[]',
	kind       TEXT NOT NULL DEFAULT 'chat',
	actor      TEXT NOT NULL DEFAULT '',
	recipient  TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS room (
	id       INTEGER PRIMARY KEY CHECK (id = 1),
	ended_at INTEGER,
	ended_by TEXT NOT NULL DEFAULT '',
	reason   TEXT NOT NULL DEFAULT ''
);
INSERT OR IGNORE INTO room (id) VALUES (1);`

// OpenStore opens (and if necessary creates) the sqlite database at path.
func OpenStore(path string) (*Store, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	// sqlite allows a single writer; one connection keeps things simple and
	// avoids SQLITE_BUSY under concurrent polling.
	db.SetMaxOpenConns(1)
	for _, q := range []string{
		"PRAGMA journal_mode=WAL",
		"PRAGMA busy_timeout=5000",
		schema,
	} {
		if _, err := db.Exec(q); err != nil {
			db.Close()
			return nil, fmt.Errorf("init db: %w", err)
		}
	}
	if err := migrate(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrate db: %w", err)
	}
	return &Store{db: db}, nil
}

// migrate adds columns introduced after the initial schema.
func migrate(db *sql.DB) error {
	columns := []struct{ name, ddl string }{
		{"mentions", "TEXT NOT NULL DEFAULT '[]'"},
		{"kind", "TEXT NOT NULL DEFAULT 'chat'"},
		{"actor", "TEXT NOT NULL DEFAULT ''"},
		{"recipient", "TEXT NOT NULL DEFAULT ''"},
	}
	for _, c := range columns {
		var n int
		err := db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('messages') WHERE name = ?`, c.name).Scan(&n)
		if err != nil {
			return err
		}
		if n == 0 {
			if _, err := db.Exec(`ALTER TABLE messages ADD COLUMN ` + c.name + ` ` + c.ddl); err != nil {
				return err
			}
		}
	}
	return nil
}

// Close closes the database.
func (s *Store) Close() error { return s.db.Close() }

// Hello claims name for a new session and returns its token. A name is
// considered taken if its current holder has been seen within ttl.
func (s *Store) Hello(ctx context.Context, name string, ttl time.Duration) (string, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()

	now := time.Now()
	var lastSeen int64
	err = tx.QueryRowContext(ctx, `SELECT last_seen FROM users WHERE name = ?`, name).Scan(&lastSeen)
	switch {
	case err == nil:
		if now.Sub(time.UnixMilli(lastSeen)) < ttl {
			return "", ErrNameTaken
		}
	case errors.Is(err, sql.ErrNoRows):
	default:
		return "", err
	}

	token, err := newToken()
	if err != nil {
		return "", err
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO users (name, token, joined_at, last_seen) VALUES (?, ?, ?, ?)
		ON CONFLICT(name) DO UPDATE SET
			name = excluded.name,
			token = excluded.token,
			joined_at = excluded.joined_at,
			last_seen = excluded.last_seen`,
		name, token, now.UnixMilli(), now.UnixMilli())
	if err != nil {
		return "", err
	}
	return token, tx.Commit()
}

// Touch verifies the username/token pair is active and records activity.
func (s *Store) Touch(ctx context.Context, name, token string, ttl time.Duration) error {
	now := time.Now()
	res, err := s.db.ExecContext(ctx, `
		UPDATE users SET last_seen = ?
		WHERE name = ? AND token = ? AND last_seen > ?`,
		now.UnixMilli(), name, token, now.Add(-ttl).UnixMilli())
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrUnauthorized
	}
	return nil
}

// Bye releases the username immediately.
func (s *Store) Bye(ctx context.Context, name, token string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM users WHERE name = ? AND token = ?`, name, token)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrUnauthorized
	}
	return nil
}

// PostMessage stores a chat message from name and returns it with its ID.
func (s *Store) PostMessage(ctx context.Context, name, text string, mentions []string) (Message, error) {
	return s.insert(ctx, Message{Kind: KindChat, Username: name, Text: text, Mentions: mentions})
}

// PostAction stores a system notice that actor performed the action described
// by text, optionally directed at recipient, and returns it with its ID.
func (s *Store) PostAction(ctx context.Context, actor, recipient, text string, mentions []string) (Message, error) {
	return s.insert(ctx, Message{
		Kind: KindAction, Username: SystemUser, Text: text,
		Actor: actor, Recipient: recipient, Mentions: mentions,
	})
}

// execer is satisfied by both *sql.DB and *sql.Tx.
type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func (s *Store) insert(ctx context.Context, m Message) (Message, error) {
	return insertWith(ctx, s.db, m)
}

func insertWith(ctx context.Context, db execer, m Message) (Message, error) {
	if m.Mentions == nil {
		m.Mentions = []string{}
	}
	mentionsJSON, err := json.Marshal(m.Mentions)
	if err != nil {
		return Message{}, err
	}
	now := time.Now()
	res, err := db.ExecContext(ctx, `
		INSERT INTO messages (username, text, created_at, mentions, kind, actor, recipient)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		m.Username, m.Text, now.UnixMilli(), string(mentionsJSON), m.Kind, m.Actor, m.Recipient)
	if err != nil {
		return Message{}, err
	}
	m.ID, err = res.LastInsertId()
	if err != nil {
		return Message{}, err
	}
	m.CreatedAt = now.Truncate(time.Millisecond)
	return m, nil
}

// RoomState reports whether, when, why and by whom the chat was ended.
func (s *Store) RoomState(ctx context.Context) (Room, error) {
	var endedAt sql.NullInt64
	var r Room
	err := s.db.QueryRowContext(ctx, `SELECT ended_at, ended_by, reason FROM room WHERE id = 1`).
		Scan(&endedAt, &r.EndedBy, &r.Reason)
	if err != nil {
		return Room{}, err
	}
	if endedAt.Valid {
		t := time.UnixMilli(endedAt.Int64)
		r.Ended, r.EndedAt = true, &t
	}
	return r, nil
}

// EndRoom marks the chat as over and records the final notice in one
// transaction. It returns ErrEnded if the chat was already ended.
func (s *Store) EndRoom(ctx context.Context, by, reason, notice string) (Room, Message, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Room{}, Message{}, err
	}
	defer tx.Rollback()

	now := time.Now().Truncate(time.Millisecond)
	res, err := tx.ExecContext(ctx, `
		UPDATE room SET ended_at = ?, ended_by = ?, reason = ?
		WHERE id = 1 AND ended_at IS NULL`, now.UnixMilli(), by, reason)
	if err != nil {
		return Room{}, Message{}, err
	}
	if n, err := res.RowsAffected(); err != nil {
		return Room{}, Message{}, err
	} else if n == 0 {
		return Room{}, Message{}, ErrEnded
	}
	msg, err := insertWith(ctx, tx, Message{Kind: KindEnd, Username: SystemUser, Actor: by, Text: notice})
	if err != nil {
		return Room{}, Message{}, err
	}
	if err := tx.Commit(); err != nil {
		return Room{}, Message{}, err
	}
	return Room{Ended: true, EndedAt: &now, EndedBy: by, Reason: reason}, msg, nil
}

// MessagesSince returns up to limit messages with an ID greater than since,
// oldest first.
func (s *Store) MessagesSince(ctx context.Context, since int64, limit int) ([]Message, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, username, text, created_at, mentions, kind, actor, recipient FROM messages
		WHERE id > ? ORDER BY id ASC LIMIT ?`, since, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	msgs := []Message{}
	for rows.Next() {
		var m Message
		var ts int64
		var mentionsJSON string
		if err := rows.Scan(&m.ID, &m.Username, &m.Text, &ts, &mentionsJSON, &m.Kind, &m.Actor, &m.Recipient); err != nil {
			return nil, err
		}
		m.CreatedAt = time.UnixMilli(ts)
		if err := json.Unmarshal([]byte(mentionsJSON), &m.Mentions); err != nil || m.Mentions == nil {
			m.Mentions = []string{}
		}
		msgs = append(msgs, m)
	}
	return msgs, rows.Err()
}

// ActiveUsers lists usernames seen within ttl, sorted by name.
func (s *Store) ActiveUsers(ctx context.Context, ttl time.Duration) ([]string, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT name FROM users WHERE last_seen > ? ORDER BY name COLLATE NOCASE`,
		time.Now().Add(-ttl).UnixMilli())
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	users := []string{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		users = append(users, name)
	}
	return users, rows.Err()
}

func newToken() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
