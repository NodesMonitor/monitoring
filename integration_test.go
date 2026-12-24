package main

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	pb "github.com/NodesMonitor/monitoring/gen/agent/v1"
	"github.com/NodesMonitor/monitoring/internal/queries"
	"github.com/NodesMonitor/monitoring/internal/storage"
	"github.com/jackc/pgx/v5/pgxpool"
)

// This test runs against a disposable Compose database with an isolated volume.
func testDatabase(t *testing.T) (*monitor, string) {
	t.Helper()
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
	t.Cleanup(db.Close)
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
	return &monitor{db: db}, id
}

func TestReplayDoesNotMoveHeartbeat(t *testing.T) {
	ctx := context.Background()
	m, id := testDatabase(t)
	db := m.db
	start := time.Now().UTC().Truncate(time.Millisecond)
	s := &pb.Sample{NodeId: id, SessionId: "test", Sequence: 2, AgentVersion: "test", MeasuredUnixMs: start.UnixMilli()}
	for i, want := range []bool{false, true, false} {
		if i == 2 {
			s.Sequence = 1
			s.Historical = true
			s.MeasuredUnixMs -= 30000
		}
		dup, err := storage.Save(ctx, db, s, start.Add(time.Duration(i)*time.Minute))
		if err != nil || dup != want {
			t.Fatalf("step %d: duplicate=%t err=%v", i, dup, err)
		}
	}
	m.started = start
	current, err := m.latest(ctx, id)
	if err != nil || current.Received == nil || !current.Received.Equal(start) {
		t.Fatalf("heartbeat was changed: %v %v", current, err)
	}
	var count int
	if err = db.QueryRow(ctx, "SELECT count(*) FROM samples WHERE node_id=$1", id).Scan(&count); err != nil || count != 2 {
		t.Fatalf("count=%d err=%v", count, err)
	}
	other := "00000000-0000-0000-0000-000000000001"
	fleet, err := m.snapshots(ctx, []string{id, other})
	if err != nil || fleet[id].Status != "online" || fleet[other].Status != "waiting" {
		t.Fatalf("fleet: %v %v", fleet, err)
	}
	empty, err := m.snapshots(ctx, []string{other})
	if _, leaked := empty[id]; err != nil || leaked {
		t.Fatal("unexpected node", err)
	}
	cpu := 12.5
	s.CpuPercent = &cpu
	s.Sequence = 3
	s.MeasuredUnixMs = start.Add(-time.Minute).UnixMilli()
	if _, err = storage.Save(ctx, db, s, start); err != nil {
		t.Fatal(err)
	}
	points, err := queries.Trend(ctx, m.db, []string{id}, 1)
	if err != nil || len(points) != 60 || points[58].CPU == nil || *points[58].CPU != cpu || points[58].RAM != nil || points[0].CPU != nil {
		t.Fatalf("trend: %v %v", points, err)
	}
	s.Historical = false
	s.Sequence = 4
	s.System = &pb.SystemInfo{Os: "Debian"}
	s.AgentUsage = &pb.AgentUsage{RssBytes: new(uint64)}
	s.Disks = &pb.DiskSample{MeasuredUnixMs: start.UnixMilli()}
	s.LoadAverage = []float64{0, 1, 2}
	s.SwapTotalBytes = new(uint64)
	for i := 0; i < 3; i++ {
		if i == 2 {
			s.SessionId = "another"
		}
		if _, err = storage.Save(ctx, db, s, start.Add(time.Duration(i+1)*time.Second)); err != nil {
			t.Fatal(err)
		}
		var hasDisks, hasOS, hasZero bool
		err = db.QueryRow(ctx, `SELECT sample ? 'disks',sample ? 'system', sample->>'swap_total_bytes'='0' FROM latest WHERE node_id=$1`, id).Scan(&hasDisks, &hasOS, &hasZero)
		if err != nil || hasDisks != (i < 2) || hasOS != (i < 2) || !hasZero {
			t.Fatalf("resources %d: %v %v %v %v", i, hasDisks, hasOS, hasZero, err)
		}
		s.System = nil
		s.Disks = nil
		s.Sequence++
	}
	err = db.QueryRow(ctx, "SELECT count(*) FROM samples WHERE node_id=$1 AND disks IS NOT NULL AND load_average[1]=0 AND swap_total_bytes=0", id).Scan(&count)
	if err != nil || count != 1 {
		t.Fatalf("duplicate disk sample: %d %v", count, err)
	}
	fleet, err = m.snapshots(ctx, []string{id})
	var summary map[string]any
	if err != nil || json.Unmarshal(fleet[id].Sample, &summary) != nil || summary["has_resources"] != true || summary["agent_usage"] != nil || summary["swap_total_bytes"] != nil {
		t.Fatal("invalid fleet summary", summary, err)
	}
	full, err := m.latest(ctx, id)
	var detail pb.Sample
	if err != nil || json.Unmarshal(full.Sample, &detail) != nil || detail.AgentUsage == nil || detail.SwapTotalBytes == nil {
		t.Fatal("missing full metrics", err)
	}
}
