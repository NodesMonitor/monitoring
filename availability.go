package main

import (
	"context"
	"encoding/json"
	"github.com/NodesMonitor/monitoring/internal/availability"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
)

func (m *monitor) report(ctx context.Context, ids []string, window time.Duration, now time.Time) (availability.Report, error) {
	from := now.Add(-window)
	rows, err := m.db.Query(ctx, `WITH selected AS (
 (SELECT DISTINCT ON (node_id,source,target) * FROM observations
 WHERE node_id=ANY($1::uuid[]) AND detected_at<$2 ORDER BY node_id,source,target,detected_at DESC,id DESC)
 UNION ALL SELECT * FROM observations WHERE node_id=ANY($1::uuid[]) AND detected_at BETWEEN $2 AND $3
 )
 SELECT node_id::text,source,target,status,since,coalesce(incident_id::text,'')
 FROM selected ORDER BY detected_at DESC,id DESC`, ids, from, now)
	if err != nil {
		return availability.Report{}, err
	}
	changes, err := pgx.CollectRows(rows, pgx.RowToStructByPos[availability.Change])
	if err != nil {
		return availability.Report{}, err
	}

	return availability.Build(ids, changes, window, now, m.gap(now)), nil
}

func (m *monitor) availability(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	days := map[string]int{"24h": 1, "7d": 7, "30d": 30, "90d": 90}[r.URL.Query().Get("period")]
	if days == 0 {
		http.Error(w, "invalid period", 400)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	var ids []string
	if id := r.PathValue("id"); id != "" {
		if !m.allowed(ctx, r) {
			http.Error(w, "forbidden", 403)
			return
		}
		ids = []string{id}
	} else {
		var err error
		ids, err = m.fleetIDs(ctx, r)
		if err != nil {
			http.Error(w, "forbidden", 403)
			return
		}
	}
	result, err := m.report(ctx, ids, time.Duration(days)*24*time.Hour, time.Now().UTC())
	if err != nil {
		http.Error(w, "unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
}
