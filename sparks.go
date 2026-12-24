package main

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/NodesMonitor/monitoring/internal/queries"
)

func (m *monitor) fleetSparks(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	ids, err := m.fleetIDs(r.Context(), r)
	if err != nil {
		http.Error(w, "forbidden", 403)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	data, err := queries.Sparks(ctx, m.db, ids, time.Now())
	if err != nil {
		http.Error(w, "sparklines unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(data)
}
