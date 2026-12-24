package main

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/NodesMonitor/monitoring/internal/availability"
	"github.com/NodesMonitor/monitoring/internal/queries"
)

func (m *monitor) report(ctx context.Context, ids []string, window time.Duration, now time.Time) (availability.Report, error) {
	changes, err := queries.Changes(ctx, m.db, ids, window, now)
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
