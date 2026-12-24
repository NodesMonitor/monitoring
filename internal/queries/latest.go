package queries

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Snapshot struct {
	Status   string          `json:"status"`
	Received *time.Time      `json:"received_at"`
	Sample   json.RawMessage `json:"sample"`
}

func Latest(ctx context.Context, db *pgxpool.Pool, id string) (Snapshot, error) {
	var s Snapshot
	err := db.QueryRow(ctx, "SELECT received_at,sample FROM latest WHERE node_id=$1", id).Scan(&s.Received, &s.Sample)
	if errors.Is(err, pgx.ErrNoRows) {
		return Snapshot{Status: "waiting"}, nil
	}
	if err != nil {
		return s, err
	}
	return s, nil
}

func Fleet(ctx context.Context, db *pgxpool.Pool, ids []string) (map[string]Snapshot, error) {
	result := make(map[string]Snapshot, len(ids))
	for _, id := range ids {
		result[id] = Snapshot{Status: "waiting"}
	}
	if len(ids) == 0 {
		return result, nil
	}
	// Full host resources are fetched from /metrics/{id} for the visible node.
	rows, err := db.Query(ctx, `SELECT node_id::text,received_at,
		(sample - ARRAY['system','interfaces','disks','agent_usage','swap_total_bytes','swap_used_bytes','load_average'])
		|| jsonb_build_object('has_resources',sample ? 'agent_usage')
		FROM latest WHERE node_id=ANY($1::uuid[])`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var s Snapshot
		if err := rows.Scan(&id, &s.Received, &s.Sample); err != nil {
			return nil, err
		}
		result[id] = s
	}
	return result, rows.Err()
}
