package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"chatagents/internal/chat"
	"chatagents/internal/hlc"
)

// ErrTemplateNameTaken is returned when a template of that name already
// exists on this node. As with rooms, the check is local: a peer's template
// of the same name is accepted, since a name is a label and not an identity.
var ErrTemplateNameTaken = errors.New("a template with that name already exists")

// PutTemplate writes a template record unconditionally. Callers settle the
// stamp first; this is for this node's own writes.
func (s *Store) PutTemplate(ctx context.Context, t chat.AgentTemplate) error {
	params, err := json.Marshal(t.Params)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, templateUpsert,
		t.ID, t.Name, t.Model, t.Persona, t.Prompt, string(t.Mode), string(params),
		t.Deleted, t.CreatedBy, t.CreatedAt.UnixMilli(), t.Updated.String())
	return err
}

// UpsertTemplate applies a template replicated from a peer, settling against
// what we hold by last-writer-wins on the record's stamp. Templates are the
// second piece of state more than one node may write — room metadata is the
// first — and settle the same way: deterministically, so every replica agrees
// however the records arrived. It reports whether anything changed.
func (s *Store) UpsertTemplate(ctx context.Context, t chat.AgentTemplate) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var storedUpdated string
	err = tx.QueryRowContext(ctx, `SELECT updated FROM agent_templates WHERE template_id = ?`, t.ID).Scan(&storedUpdated)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if err == nil {
		stored, perr := hlc.ParseStamp(storedUpdated)
		if perr == nil && !stored.Before(t.Updated) {
			return false, tx.Commit()
		}
	}

	params, merr := json.Marshal(t.Params)
	if merr != nil {
		return false, merr
	}
	if _, err := tx.ExecContext(ctx, templateUpsert,
		t.ID, t.Name, t.Model, t.Persona, t.Prompt, string(t.Mode), string(params),
		t.Deleted, t.CreatedBy, t.CreatedAt.UnixMilli(), t.Updated.String()); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

const templateUpsert = `
	INSERT INTO agent_templates
		(template_id, name, model, persona, prompt, mode, params, deleted, created_by, created_at, updated)
	VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	ON CONFLICT(template_id) DO UPDATE SET
		name       = excluded.name,
		model      = excluded.model,
		persona    = excluded.persona,
		prompt     = excluded.prompt,
		mode       = excluded.mode,
		params     = excluded.params,
		deleted    = excluded.deleted,
		created_by = excluded.created_by,
		updated    = excluded.updated`

// Template returns one template by id, tombstones included, so a caller can
// tell "deleted" from "never existed".
func (s *Store) Template(ctx context.Context, id string) (chat.AgentTemplate, error) {
	rows, err := s.db.QueryContext(ctx, templateSelect+` WHERE template_id = ?`, id)
	if err != nil {
		return chat.AgentTemplate{}, err
	}
	defer rows.Close()
	out, err := scanTemplates(rows)
	if err != nil {
		return chat.AgentTemplate{}, err
	}
	if len(out) == 0 {
		return chat.AgentTemplate{}, ErrNotFound
	}
	return out[0], nil
}

// Templates lists the live templates, by name. Tombstones are hidden.
func (s *Store) Templates(ctx context.Context) ([]chat.AgentTemplate, error) {
	rows, err := s.db.QueryContext(ctx,
		templateSelect+` WHERE deleted = 0 ORDER BY name COLLATE NOCASE, template_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTemplates(rows)
}

// TemplatesAll lists every template record including tombstones, for
// replication.
func (s *Store) TemplatesAll(ctx context.Context) ([]chat.AgentTemplate, error) {
	rows, err := s.db.QueryContext(ctx, templateSelect+` ORDER BY template_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTemplates(rows)
}

// TemplateNameAvailable reports whether no live template other than exclude
// already uses the name, compared case-insensitively.
func (s *Store) TemplateNameAvailable(ctx context.Context, name, exclude string) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM agent_templates
		WHERE name = ? COLLATE NOCASE AND deleted = 0 AND template_id <> ?`,
		name, exclude).Scan(&n)
	if err != nil {
		return false, err
	}
	return n == 0, nil
}

const templateSelect = `
	SELECT template_id, name, model, persona, prompt, mode, params, deleted, created_by, created_at, updated
	FROM agent_templates`

func scanTemplates(rows *sql.Rows) ([]chat.AgentTemplate, error) {
	out := []chat.AgentTemplate{}
	for rows.Next() {
		var t chat.AgentTemplate
		var mode, params, updated string
		var createdAt int64
		if err := rows.Scan(&t.ID, &t.Name, &t.Model, &t.Persona, &t.Prompt, &mode, &params,
			&t.Deleted, &t.CreatedBy, &createdAt, &updated); err != nil {
			return nil, err
		}
		t.Mode = chat.AgentMode(mode)
		t.CreatedAt = time.UnixMilli(createdAt)
		t.Updated, _ = hlc.ParseStamp(updated)
		if err := json.Unmarshal([]byte(params), &t.Params); err != nil {
			t.Params = chat.DefaultAgentParams()
		}
		out = append(out, t)
	}
	return out, rows.Err()
}
