package main

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	access "github.com/NodesMonitor/monitoring/gen/backend/v1"
	"github.com/NodesMonitor/monitoring/internal/queries"
	"github.com/NodesMonitor/monitoring/internal/stream"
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

func (m *monitor) snapshots(ctx context.Context, ids []string) (map[string]queries.Snapshot, error) {
	snapshots, err := queries.Fleet(ctx, m.db, ids)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	for id, s := range snapshots {
		if s.Received != nil {
			s.Status = m.liveStatus(*s.Received, now)
			snapshots[id] = s
		}
	}
	return snapshots, nil
}

func (m *monitor) watchFleet(w http.ResponseWriter, r *http.Request) {
	stream.Serve(w, r, func(ctx context.Context) ([]string, error) {
		return m.fleetIDs(ctx, r)
	}, m.snapshots)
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
	points, err := queries.Trend(ctx, m.db, ids, step)
	if err != nil {
		http.Error(w, "unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(points)
}
