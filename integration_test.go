package main

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	pb "github.com/NodesMonitor/monitoring/gen/agent/v1"
	"github.com/jackc/pgx/v5/pgxpool"
)

// This test runs against a disposable Compose database with an isolated volume.
func TestReplayDoesNotMoveHeartbeat(t *testing.T) {
	if os.Getenv("NM_TEST_DB") != "1" {
		t.Skip("requires a disposable TimescaleDB instance")
	}
	ctx := context.Background()
	secret, err := os.ReadFile("/run/secrets/monitoring")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig("host=db user=monitoring dbname=nodemonitor")
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.Password = strings.TrimSpace(string(secret))
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	if err = migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	var id string
	if err = db.QueryRow(ctx, "SELECT gen_random_uuid()::text").Scan(&id); err != nil {
		t.Fatal(err)
	}
	start := time.Now().UTC().Truncate(time.Millisecond)
	s := &pb.Sample{NodeId: id, SessionId: "test", Sequence: 2, AgentVersion: "test", MeasuredUnixMs: start.UnixMilli()}
	for i, want := range []bool{false, true, false} {
		if i == 2 {
			s.Sequence = 1
			s.Historical = true
			s.MeasuredUnixMs -= 30000
		}
		dup, err := save(ctx, db, s, start.Add(time.Duration(i)*time.Minute))
		if err != nil || dup != want {
			t.Fatalf("step %d: duplicate=%t err=%v", i, dup, err)
		}
	}
	m := &monitor{db: db, started: start}
	current, err := m.latest(ctx, id)
	if err != nil || current.Received == nil || !current.Received.Equal(start) {
		t.Fatalf("heartbeat was changed: %v %v", current, err)
	}
	var count int
	if err = db.QueryRow(ctx, "SELECT count(*) FROM samples WHERE node_id=$1", id).Scan(&count); err != nil || count != 2 {
		t.Fatalf("count=%d err=%v", count, err)
	}
}
