// Package store is the per-node sqlite replica of the cluster's rooms,
// messages, membership and peers.
//
// It is deliberately dumb: it persists and queries, and leaves clock
// management, ordering policy and access control to its callers. Stamps always
// arrive from outside, so a caller can replay a remote node's history without
// the store inventing timestamps of its own.
package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"chatagents/internal/chat"

	_ "modernc.org/sqlite"
)

// Errors returned by the store. Callers map these to HTTP status codes.
var (
	// ErrNotFound is returned when a room, node or session does not exist.
	ErrNotFound = errors.New("not found")
	// ErrNameTaken is returned when a session name is held by an active user
	// of this node.
	ErrNameTaken = errors.New("name already in use on this node")
	// ErrRoomExists is returned when a room name is already in use.
	ErrRoomExists = errors.New("a room with that name already exists")
)

// Store is a node's sqlite replica.
type Store struct {
	db *sql.DB
	// now is the time source, injectable for tests.
	now func() time.Time
}

// Open opens (creating if needed) the replica at path and brings its schema up
// to date.
func Open(path string) (*Store, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	// sqlite takes one writer at a time. A single connection serialises
	// writes in-process rather than letting them collide and retry, which
	// matters more here than read concurrency: a node's own appends must
	// keep their seq order, and reads are cheap and local.
	db.SetMaxOpenConns(1)
	for _, pragma := range []string{
		"PRAGMA journal_mode=WAL",
		"PRAGMA busy_timeout=5000",
		"PRAGMA foreign_keys=ON",
	} {
		if _, err := db.Exec(pragma); err != nil {
			db.Close()
			return nil, fmt.Errorf("store: %s: %w", pragma, err)
		}
	}
	if err := applyMigrations(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("store: migrate: %w", err)
	}
	return &Store{db: db, now: time.Now}, nil
}

// SetClock replaces the store's time source. For tests.
func (s *Store) SetClock(now func() time.Time) { s.now = now }

// Close closes the replica.
func (s *Store) Close() error { return s.db.Close() }

// DB exposes the underlying handle for packages that need their own tables.
func (s *Store) DB() *sql.DB { return s.db }

// applyMigrations runs any migrations the file has not seen, tracking progress
// in sqlite's user_version so no bookkeeping table is needed.
func applyMigrations(db *sql.DB) error {
	var version int
	if err := db.QueryRow("PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	if version > len(migrations) {
		return fmt.Errorf("database is at schema version %d, newer than this binary's %d",
			version, len(migrations))
	}
	for i := version; i < len(migrations); i++ {
		tx, err := db.Begin()
		if err != nil {
			return err
		}
		if _, err := tx.Exec(migrations[i]); err != nil {
			tx.Rollback()
			return fmt.Errorf("migration %d: %w", i+1, err)
		}
		// PRAGMA does not accept a bound parameter.
		if _, err := tx.Exec(fmt.Sprintf("PRAGMA user_version = %d", i+1)); err != nil {
			tx.Rollback()
			return fmt.Errorf("migration %d: set version: %w", i+1, err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("migration %d: commit: %w", i+1, err)
		}
	}
	return nil
}

// Identity returns this node's identity, minting and persisting one on first
// run. The id is random and permanent; name is the operator-facing label and is
// updated to match whatever the node was started with.
func (s *Store) Identity(ctx context.Context, name string) (chat.Identity, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return chat.Identity{}, err
	}
	defer tx.Rollback()

	var id chat.Identity
	err = tx.QueryRowContext(ctx, `SELECT node_id, node_name FROM local WHERE id = 1`).
		Scan(&id.NodeID, &id.Name)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		nodeID, err := newID()
		if err != nil {
			return chat.Identity{}, err
		}
		id = chat.Identity{NodeID: nodeID, Name: name}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO local (id, node_id, node_name, created_at) VALUES (1, ?, ?, ?)`,
			id.NodeID, id.Name, s.now().UnixMilli()); err != nil {
			return chat.Identity{}, err
		}
	case err != nil:
		return chat.Identity{}, err
	case name != "" && name != id.Name:
		// Renaming a node is allowed; its id is what the cluster tracks.
		if _, err := tx.ExecContext(ctx, `UPDATE local SET node_name = ? WHERE id = 1`, name); err != nil {
			return chat.Identity{}, err
		}
		id.Name = name
	}
	return id, tx.Commit()
}

// newID returns a short random hex id, used for nodes, rooms and agents. Eight
// bytes is far more than enough to avoid collision among a handful of machines
// and keeps ids readable in logs and URLs.
func newID() (string, error) {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// NewAgentID returns an id for a new agent.
func NewAgentID() (string, error) { return newID() }

// NewTemplateID returns an id for a new agent template. Random rather than
// derived from the name, as a room's is: two operators who each save a
// "marina" on different machines have described two agents, not one, and
// merging them would silently lose one of the descriptions.
func NewTemplateID() (string, error) { return newID() }

// NewPromptID returns an id for a new saved system prompt. Random for the
// same reason a template's is: two operators saving a "terse" prompt on two
// machines have written two prompts, and neither should silently win.
func NewPromptID() (string, error) { return newID() }

// RoomID derives a room's id from its name, so two nodes that independently
// create a room of the same name create the *same* room and their histories
// merge.
//
// This matters most for the room every node seeds on first run: without it,
// two machines started independently each get their own "lounge" and an
// operator sees two identical entries, neither containing the other's
// messages. With it, they are one room and nothing has to be reconciled.
//
// A renamed room keeps its original id, so a name and an id can drift apart.
// That is why nothing depends on this holding — it removes the common
// collision rather than making collisions impossible.
func RoomID(name string) string {
	sum := sha256.Sum256([]byte(strings.ToLower(strings.TrimSpace(name))))
	return hex.EncodeToString(sum[:8])
}

// NewToken returns an opaque session token.
func NewToken() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
