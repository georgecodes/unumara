package store

import (
	"context"
	"database/sql"
	"errors"

	"chatagents/internal/hlc"
)

// ClockState finds the latest local stamp and the latest remote stamp within
// the drift bound. Local stamps must survive even a large wall-clock rollback;
// remote history beyond the bound was stored but never trusted by the clock.
// Metadata includes tombstones, which must not become newer than our next edit.
func (s *Store) ClockState(ctx context.Context, node string, maxRemoteWall int64) (local, remote hlc.Stamp, err error) {
	for _, q := range []struct {
		where string
		args  []any
		dst   *hlc.Stamp
	}{
		{"node_id = ?", []any{node}, &local},
		{"node_id <> ? AND wall <= ?", []any{node, maxRemoteWall}, &remote},
	} {
		err = s.db.QueryRowContext(ctx, `SELECT wall, logical, node_id FROM messages WHERE `+q.where+`
			ORDER BY wall DESC, logical DESC, node_id DESC LIMIT 1`, q.args...).Scan(&q.dst.Wall, &q.dst.Logical, &q.dst.Node)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return local, remote, err
		}
	}
	rows, err := s.db.QueryContext(ctx, `SELECT updated FROM rooms
		UNION ALL SELECT updated FROM nodes
		UNION ALL SELECT updated FROM agents
		UNION ALL SELECT updated FROM agent_templates`)
	if err != nil {
		return local, remote, err
	}
	defer rows.Close()
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return local, remote, err
		}
		stamp, err := hlc.ParseStamp(raw)
		if err != nil {
			// A row nothing can parse is a row every other reader already
			// ignores. Refusing to start over it would leave the operator
			// editing sqlite by hand to get the node back.
			continue
		}
		if stamp.Node == node {
			if local.Before(stamp) {
				local = stamp
			}
		} else if stamp.Wall <= maxRemoteWall && remote.Before(stamp) {
			remote = stamp
		}
	}
	return local, remote, rows.Err()
}
