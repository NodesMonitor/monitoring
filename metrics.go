package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	access "github.com/NodesMonitor/monitoring/gen/backend/v1"
	"github.com/NodesMonitor/monitoring/internal/queries"
	"github.com/NodesMonitor/monitoring/internal/stream"
)

func (m *monitor) allowed(ctx context.Context, r *http.Request) bool {
	cookie, err := r.Cookie("__Host-nm")
	if err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	_, err = m.auth.CheckUser(ctx, &access.UserRequest{Session: cookie.Value, NodeId: r.PathValue("id")})
	return err == nil
}

func (m *monitor) metrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !m.allowed(r.Context(), r) {
		http.Error(w, "forbidden", 403)
		return
	}
	s, err := m.latest(r.Context(), r.PathValue("id"))
	if err != nil {
		http.Error(w, "unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s)
}

func (m *monitor) watch(w http.ResponseWriter, r *http.Request) {
	stream.Serve(w, r, func(ctx context.Context) (string, error) {
		if !m.allowed(ctx, r) {
			return "", errors.New("access denied")
		}
		return r.PathValue("id"), nil
	}, m.latest)
}

func (m *monitor) latest(ctx context.Context, id string) (queries.Snapshot, error) {
	s, err := queries.Latest(ctx, m.db, id)
	if err == nil && s.Received != nil {
		s.Status = m.liveStatus(*s.Received, time.Now())
	}
	return s, err
}
