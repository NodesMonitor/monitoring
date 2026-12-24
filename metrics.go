package main

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/jackc/pgx/v5"
	"net/http"
	"time"

	access "github.com/NodesMonitor/monitoring/gen/backend/v1"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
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
	if !m.allowed(r.Context(), r) {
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
		s, err := m.latest(ctx, r.PathValue("id"))
		if err != nil {
			return
		}
		write, cancel := context.WithTimeout(ctx, 3*time.Second)
		err = wsjson.Write(write, conn, s)
		cancel()
		if err != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		if !m.allowed(ctx, r) {
			return
		}
	}
}

type snapshot struct {
	Status   string          `json:"status"`
	Received *time.Time      `json:"received_at"`
	Sample   json.RawMessage `json:"sample"`
}

func (m *monitor) latest(ctx context.Context, id string) (snapshot, error) {
	var s snapshot
	err := m.db.QueryRow(ctx, "SELECT received_at,sample FROM latest WHERE node_id=$1", id).Scan(&s.Received, &s.Sample)
	if errors.Is(err, pgx.ErrNoRows) {
		return snapshot{Status: "waiting"}, nil
	}
	if err != nil {
		return s, err
	}
	s.Status = m.liveStatus(*s.Received, time.Now())
	return s, nil
}
