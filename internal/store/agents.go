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

// ErrAgentNameTaken is returned when an agent name is already in use on its
// home node, by another agent or by an active human session.
var ErrAgentNameTaken = errors.New("that name is already in use on that node")

// PutAgent writes an agent record. The caller is responsible for having
// established that this node may write it — see room.Service.
func (s *Store) PutAgent(ctx context.Context, a chat.Agent) error {
	params, err := json.Marshal(a.Params)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO agents
			(agent_id, home_node, room_id, name, model, persona, prompt, mode, enabled, params, deleted, created_at, updated)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(agent_id) DO UPDATE SET
			home_node = excluded.home_node,
			room_id   = excluded.room_id,
			name      = excluded.name,
			model     = excluded.model,
			persona   = excluded.persona,
			prompt    = excluded.prompt,
			mode      = excluded.mode,
			enabled   = excluded.enabled,
			params    = excluded.params,
			deleted   = excluded.deleted,
			updated   = excluded.updated`,
		a.ID, a.Home, a.Room, a.Name, a.Model, a.Persona, a.Prompt, string(a.Mode),
		a.Enabled, string(params), a.Deleted, a.CreatedAt.UnixMilli(), a.Updated.String())
	return err
}

// UpsertAgent applies an agent record replicated from a peer, settling against
// what we hold by last-writer-wins on the record's stamp. It reports whether
// anything changed.
func (s *Store) UpsertAgent(ctx context.Context, a chat.Agent) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var storedUpdated string
	err = tx.QueryRowContext(ctx, `SELECT updated FROM agents WHERE agent_id = ?`, a.ID).Scan(&storedUpdated)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if err == nil {
		stored, perr := hlc.ParseStamp(storedUpdated)
		if perr == nil && !stored.Before(a.Updated) {
			return false, tx.Commit()
		}
	}

	params, merr := json.Marshal(a.Params)
	if merr != nil {
		return false, merr
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO agents
			(agent_id, home_node, room_id, name, model, persona, prompt, mode, enabled, params, deleted, created_at, updated)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(agent_id) DO UPDATE SET
			home_node = excluded.home_node,
			room_id   = excluded.room_id,
			name      = excluded.name,
			model     = excluded.model,
			persona   = excluded.persona,
			prompt    = excluded.prompt,
			mode      = excluded.mode,
			enabled   = excluded.enabled,
			params    = excluded.params,
			deleted   = excluded.deleted,
			updated   = excluded.updated`,
		a.ID, a.Home, a.Room, a.Name, a.Model, a.Persona, a.Prompt, string(a.Mode),
		a.Enabled, string(params), a.Deleted, a.CreatedAt.UnixMilli(), a.Updated.String()); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

// Agent returns one agent by id, tombstones included — a caller replicating
// state needs to see a deletion, and a caller resolving an id needs to know
// the difference between "deleted" and "never existed".
func (s *Store) Agent(ctx context.Context, id string) (chat.Agent, error) {
	rows, err := s.db.QueryContext(ctx, agentSelect+` WHERE agent_id = ?`, id)
	if err != nil {
		return chat.Agent{}, err
	}
	defer rows.Close()
	agents, err := scanAgents(rows)
	if err != nil {
		return chat.Agent{}, err
	}
	if len(agents) == 0 {
		return chat.Agent{}, ErrNotFound
	}
	return agents[0], nil
}

// Agents lists the live agents in the cluster, by name. Tombstones are hidden.
func (s *Store) Agents(ctx context.Context) ([]chat.Agent, error) {
	rows, err := s.db.QueryContext(ctx,
		agentSelect+` WHERE deleted = 0 ORDER BY name COLLATE NOCASE, agent_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanAgents(rows)
}

// AgentsAll lists every agent record including tombstones, for replication.
func (s *Store) AgentsAll(ctx context.Context) ([]chat.Agent, error) {
	rows, err := s.db.QueryContext(ctx, agentSelect+` ORDER BY agent_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanAgents(rows)
}

// AgentsHomedAt lists the live agents a given node is responsible for running.
func (s *Store) AgentsHomedAt(ctx context.Context, nodeID string) ([]chat.Agent, error) {
	rows, err := s.db.QueryContext(ctx,
		agentSelect+` WHERE home_node = ? AND deleted = 0 ORDER BY name COLLATE NOCASE`, nodeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanAgents(rows)
}

// AgentNameAvailable reports whether a name can be used by an agent homed at
// nodeID, excluding the agent with id exclude (so renaming to the same name is
// not a conflict with itself).
//
// Agents and human sessions share one namespace per node, because they share
// the room: two participants called "marina" on one node could not be told
// apart in a mention.
func (s *Store) AgentNameAvailable(ctx context.Context, nodeID, name, exclude string, ttl time.Duration) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM agents
		WHERE home_node = ? AND name = ? COLLATE NOCASE AND deleted = 0 AND agent_id <> ?`,
		nodeID, name, exclude).Scan(&n)
	if err != nil {
		return false, err
	}
	if n > 0 {
		return false, nil
	}
	err = s.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM sessions WHERE name = ? COLLATE NOCASE AND last_seen > ?`,
		name, s.now().Add(-ttl).UnixMilli()).Scan(&n)
	if err != nil {
		return false, err
	}
	return n == 0, nil
}

const agentSelect = `
	SELECT agent_id, home_node, room_id, name, model, persona, prompt, mode, enabled, params, deleted, created_at, updated
	FROM agents`

func scanAgents(rows *sql.Rows) ([]chat.Agent, error) {
	out := []chat.Agent{}
	for rows.Next() {
		var a chat.Agent
		var mode, params, updated string
		var createdAt int64
		if err := rows.Scan(&a.ID, &a.Home, &a.Room, &a.Name, &a.Model, &a.Persona, &a.Prompt,
			&mode, &a.Enabled, &params, &a.Deleted, &createdAt, &updated); err != nil {
			return nil, err
		}
		a.Mode = chat.AgentMode(mode)
		a.CreatedAt = time.UnixMilli(createdAt)
		a.Updated, _ = hlc.ParseStamp(updated)
		if err := json.Unmarshal([]byte(params), &a.Params); err != nil {
			a.Params = chat.DefaultAgentParams()
		}
		out = append(out, a)
	}
	return out, rows.Err()
}
