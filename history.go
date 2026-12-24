package main

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/NodesMonitor/monitoring/internal/queries"
)

type window struct{ minutes, slots int }

var windows = map[string]window{
	"1h": {1, 60}, "6h": {2, 180}, "24h": {5, 288},
	"7d": {30, 336}, "30d": {120, 360}, "90d": {360, 360}, "365d": {1440, 365},
}
var metricGroups = map[string][]string{
	"memory": {"cpu", "ram", "swap"}, "load": {"load1", "load5", "load15"},
	"network": {"rx", "tx"}, "disk": {"disk"}, "io": {"read", "write"},
	"agent": {"agent_cpu", "agent_rss", "agent_rx", "agent_tx", "buffer_bytes", "buffer_samples"},
}

func (m *monitor) nodeHistory(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	q := r.URL.Query()
	period, ok := windows[q.Get("period")]
	metrics := metricGroups[q.Get("group")]
	if !ok || len(metrics) == 0 {
		http.Error(w, "invalid history request", 400)
		return
	}
	if !m.allowed(r.Context(), r) {
		http.Error(w, "forbidden", 403)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
	defer cancel()
	h, err := queries.ReadHistory(ctx, m.db, r.PathValue("id"), period.minutes, period.slots, metrics, time.Now())
	if err != nil {
		http.Error(w, "history unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(h)
}
