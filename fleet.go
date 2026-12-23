package main

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	access "github.com/NodesMonitor/monitoring/gen/backend/v1"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func (m *monitor) fleetIDs(ctx context.Context, r *http.Request) ([]string, error) {
	cookie, err := r.Cookie("__Host-nm")
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	fleet, err := m.auth.ListNodes(ctx, &access.FleetRequest{Session: cookie.Value})
	if err != nil {
		return nil, err
	}
	return fleet.NodeIds, nil
}

func (m *monitor) snapshots(ctx context.Context, ids []string) (map[string]snapshot, error) {
	result := make(map[string]snapshot, len(ids))
	for _, id := range ids {
		result[id] = snapshot{Status: "waiting"}
	}
	if len(ids) == 0 {
		return result, nil
	}
	// Full host resources are fetched from /metrics/{id} for the visible node.
	rows, err := m.db.Query(ctx, `SELECT node_id::text,received_at,
		(sample - ARRAY['system','interfaces','disks','agent_usage','swap_total_bytes','swap_used_bytes','load_average'])
		|| jsonb_build_object('has_resources',sample ? 'agent_usage')
		FROM latest WHERE node_id=ANY($1::uuid[])`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	now := time.Now()
	for rows.Next() {
		var id string
		var s snapshot
		if err := rows.Scan(&id, &s.Received, &s.Sample); err != nil {
			return nil, err
		}
		s.Status = state(*s.Received, m.observingSince(), now)
		result[id] = s
	}
	return result, rows.Err()
}

func (m *monitor) watchFleet(w http.ResponseWriter, r *http.Request) {
	ids, err := m.fleetIDs(r.Context(), r)
	if err != nil {
		http.Error(w, "forbidden", 403)
		return
	}
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer conn.CloseNow()
	ctx := conn.CloseRead(r.Context())
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		rows, err := m.snapshots(ctx, ids)
		if err != nil {
			return
		}
		write, cancel := context.WithTimeout(ctx, 3*time.Second)
		err = wsjson.Write(write, conn, rows)
		cancel()
		if err != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		ids, err = m.fleetIDs(ctx, r)
		if err != nil {
			return
		}
	}
}

type trendPoint struct {
	Time time.Time `json:"time"`
	CPU  *float64  `json:"cpu"`
	RAM  *float64  `json:"ram"`
}

// Average within each node first so frequent senders do not dominate the chart.
func (m *monitor) trend(ctx context.Context, ids []string, step int) ([]trendPoint, error) {
	rows, err := m.db.Query(ctx, `
 WITH bounds AS (
  SELECT make_interval(mins => $2::int) step,
    date_bin(make_interval(mins => $2::int),now(),'2000-01-01'::timestamptz) last
 ), per_node AS (
  SELECT node_id, date_bin(step,measured_at,last) bucket, avg(cpu_percent) cpu,
         avg(100.0*ram_used_bytes/nullif(ram_total_bytes,0)) ram
  FROM samples CROSS JOIN bounds
  WHERE node_id=ANY($1::uuid[]) AND measured_at>=last-59*step AND measured_at<=now()
  GROUP BY node_id,bucket
 )
 SELECT t,avg(cpu)::float8,avg(ram)::float8
 FROM bounds CROSS JOIN LATERAL generate_series(last-59*step,last,step) t
 LEFT JOIN per_node ON bucket=t GROUP BY t ORDER BY t`, ids, step)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	points := make([]trendPoint, 0, 60)
	for rows.Next() {
		var p trendPoint
		if err = rows.Scan(&p.Time, &p.CPU, &p.RAM); err != nil {
			return nil, err
		}
		points = append(points, p)
	}
	return points, rows.Err()
}

func (m *monitor) fleetTrend(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	step := map[string]int{"1h": 1, "6h": 6, "24h": 24}[r.URL.Query().Get("period")]
	if step == 0 {
		http.Error(w, "invalid period", 400)
		return
	}
	ids, err := m.fleetIDs(r.Context(), r)
	if err != nil {
		http.Error(w, "forbidden", 403)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	points, err := m.trend(ctx, ids, step)
	if err != nil {
		http.Error(w, "unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(points)
}
