package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"chatagents/internal/chat"
	"chatagents/internal/hlc"
)

// ErrPromptNameTaken is returned when a saved prompt of that name already
// exists on this node. As with templates the check is local: a peer's prompt
// of the same name is accepted, since a name is a label and not an identity.
var ErrPromptNameTaken = errors.New("a prompt with that name already exists")

// PutPrompt writes a prompt record unconditionally. Callers settle the stamp
// first; this is for this node's own writes.
func (s *Store) PutPrompt(ctx context.Context, p chat.Prompt) error {
	_, err := s.db.ExecContext(ctx, promptUpsert,
		p.ID, p.Name, p.Text, p.Deleted, p.CreatedBy, p.CreatedAt.UnixMilli(), p.Updated.String())
	return err
}

// UpsertPrompt applies a prompt replicated from a peer, settling against what
// we hold by last-writer-wins on the record's stamp, as a template does. It
// reports whether anything changed.
func (s *Store) UpsertPrompt(ctx context.Context, p chat.Prompt) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var storedUpdated string
	err = tx.QueryRowContext(ctx, `SELECT updated FROM prompts WHERE prompt_id = ?`, p.ID).Scan(&storedUpdated)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if err == nil {
		stored, perr := hlc.ParseStamp(storedUpdated)
		if perr == nil && !stored.Before(p.Updated) {
			return false, tx.Commit()
		}
	}
	if _, err := tx.ExecContext(ctx, promptUpsert,
		p.ID, p.Name, p.Text, p.Deleted, p.CreatedBy, p.CreatedAt.UnixMilli(), p.Updated.String()); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

const promptUpsert = `
	INSERT INTO prompts
		(prompt_id, name, text, deleted, created_by, created_at, updated)
	VALUES (?, ?, ?, ?, ?, ?, ?)
	ON CONFLICT(prompt_id) DO UPDATE SET
		name       = excluded.name,
		text       = excluded.text,
		deleted    = excluded.deleted,
		created_by = excluded.created_by,
		updated    = excluded.updated`

// Prompt returns one prompt by id, tombstones included, so a caller can tell
// "deleted" from "never existed".
func (s *Store) Prompt(ctx context.Context, id string) (chat.Prompt, error) {
	rows, err := s.db.QueryContext(ctx, promptSelect+` WHERE prompt_id = ?`, id)
	if err != nil {
		return chat.Prompt{}, err
	}
	defer rows.Close()
	out, err := scanPrompts(rows)
	if err != nil {
		return chat.Prompt{}, err
	}
	if len(out) == 0 {
		return chat.Prompt{}, ErrNotFound
	}
	return out[0], nil
}

// Prompts lists the live prompts, by name. Tombstones are hidden.
func (s *Store) Prompts(ctx context.Context) ([]chat.Prompt, error) {
	rows, err := s.db.QueryContext(ctx,
		promptSelect+` WHERE deleted = 0 ORDER BY name COLLATE NOCASE, prompt_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanPrompts(rows)
}

// PromptsAll lists every prompt record including tombstones, for replication.
func (s *Store) PromptsAll(ctx context.Context) ([]chat.Prompt, error) {
	rows, err := s.db.QueryContext(ctx, promptSelect+` ORDER BY prompt_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanPrompts(rows)
}

// PromptNameAvailable reports whether no live prompt other than exclude
// already uses the name, compared case-insensitively.
func (s *Store) PromptNameAvailable(ctx context.Context, name, exclude string) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM prompts
		WHERE name = ? COLLATE NOCASE AND deleted = 0 AND prompt_id <> ?`,
		name, exclude).Scan(&n)
	if err != nil {
		return false, err
	}
	return n == 0, nil
}

const promptSelect = `
	SELECT prompt_id, name, text, deleted, created_by, created_at, updated
	FROM prompts`

func scanPrompts(rows *sql.Rows) ([]chat.Prompt, error) {
	out := []chat.Prompt{}
	for rows.Next() {
		var p chat.Prompt
		var updated string
		var createdAt int64
		if err := rows.Scan(&p.ID, &p.Name, &p.Text, &p.Deleted, &p.CreatedBy, &createdAt, &updated); err != nil {
			return nil, err
		}
		p.CreatedAt = time.UnixMilli(createdAt)
		p.Updated, _ = hlc.ParseStamp(updated)
		out = append(out, p)
	}
	return out, rows.Err()
}
