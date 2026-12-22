package main

import (
	"context"
	"encoding/json"
	"net/http"
	"time"
)

// 30 two-minute buckets for every authorized node in one round-trip.
type spark struct {
	CPU [30]*float64 `json:"cpu"`
	RAM [30]*float64 `json:"ram"`
}

func (m *monitor) sparks(ctx context.Context, ids []string, now time.Time) (map[string]*spark, error) {
	result := make(map[string]*spark)
	if len(ids) == 0 {
		return result, nil
	}
	start := now.UTC().Truncate(2 * time.Minute).Add(-58 * time.Minute)
	rows, err := m.db.Query(ctx, `SELECT node_id::text,floor(extract(epoch FROM measured_at-$2::timestamptz)/120)::int AS idx,
   avg(cpu_percent),avg(100::float8*ram_used_bytes/nullif(ram_total_bytes,0))
   FROM samples WHERE node_id=ANY($1::uuid[]) AND measured_at>=$2 AND measured_at<=$3
   GROUP BY node_id,idx`, ids, start, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var i int
		var cpu, ram *float64
		if err := rows.Scan(&id, &i, &cpu, &ram); err != nil {
			return nil, err
		}
		if result[id] == nil {
			result[id] = &spark{}
		}
		result[id].CPU[i], result[id].RAM[i] = cpu, ram
	}
	return result, rows.Err()
}
func (m *monitor) fleetSparks(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	ids, err := m.fleetIDs(r.Context(), r)
	if err != nil {
		http.Error(w, "forbidden", 403)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	data, err := m.sparks(ctx, ids, time.Now())
	if err != nil {
		http.Error(w, "sparklines unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(data)
}
