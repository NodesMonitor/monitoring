package main

import (
	"context"
	"testing"
	"time"

	pb "github.com/NodesMonitor/monitoring/gen/agent/v1"
)

func TestThresholds(t *testing.T) {
	r := rule{Source: "cpu", Threshold: 90, Minutes: 5}
	start := time.Unix(1000, 0)
	var st timerState
	check := func(sec int, value float64, want string) {
		t.Helper()
		now := start.Add(time.Duration(sec) * time.Second)
		var action string
		st, action = r.advance(st, "session", now.UnixMilli(), now, value)
		if action != want {
			t.Fatalf("%d: got %q want %q", sec, action, want)
		}
	}
	check(0, 90, "")
	check(30, 91, "")
	for sec := 90; sec < 390; sec += 30 {
		check(sec, 95, "")
	}
	check(390, 91, "open")
	check(420, 90, "")
	check(420, 90, "")
	check(450, 92, "")
	check(480, 89, "")
	check(540, 89, "")
	check(570, 90, "recovered")
	if v := (rule{Source: "ram"}).readings(&pb.Sample{RamUsedBytes: new(uint64(96)), RamTotalBytes: new(uint64(100))}); v[""] != 96 {
		t.Fatal(v)
	}
}
func TestThresholdEvents(t *testing.T) {
	m, id := testDatabase(t)
	ctx := context.Background()
	defer m.db.Exec(ctx, "DELETE FROM event_outbox WHERE node_id=$1", id)
	defer m.db.Exec(ctx, "DELETE FROM active_rules WHERE node_id=$1", id)
	_, err := m.db.Exec(ctx, `INSERT INTO active_rules(node_id,source,threshold,hold_minutes,revision)
 VALUES ($1,'disk',85,0,gen_random_uuid()),($1,'ram',95,0,gen_random_uuid())`, id)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now().UTC().Truncate(time.Second)
	s := &pb.Sample{NodeId: id, SessionId: "test", AgentVersion: "test"}
	send := func(sec int, usage uint64, historical bool) {
		t.Helper()
		now := start.Add(time.Duration(sec) * time.Second)
		s.Historical = historical
		s.Sequence = uint64(sec + 1)
		s.MeasuredUnixMs = now.UnixMilli()
		s.RamUsedBytes = &usage
		s.RamTotalBytes = new(uint64(100))
		s.Disks = &pb.DiskSample{MeasuredUnixMs: now.UnixMilli()}
		for _, mount := range []string{"/", "/opt"} {
			s.Disks.Filesystems = append(s.Disks.Filesystems, &pb.Filesystem{Mount: mount, TotalBytes: new(uint64(100)), UsedBytes: &usage, AvailableBytes: new(100 - usage)})
		}
		if _, err := save(ctx, m.db, s, now); err != nil {
			t.Fatal(err)
		}
	}
	count := func(want int) {
		t.Helper()
		var n int
		if err := m.db.QueryRow(ctx, "SELECT count(*) FROM event_outbox WHERE node_id=$1", id).Scan(&n); err != nil || n != want {
			t.Fatal(n, want, err)
		}
	}
	send(0, 99, true)
	count(0)
	send(30, 99, false)
	send(30, 99, false)
	count(3)
	send(60, 70, false)
	send(75, 70, true)
	count(3)
	send(90, 60, false)
	count(6)
	send(120, 60, false)
	count(6)
}
