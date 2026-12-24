package main

import (
	"context"
	"testing"
	"time"

	"github.com/NodesMonitor/monitoring/internal/observer"
	"github.com/NodesMonitor/monitoring/internal/probes"
	"github.com/jackc/pgx/v5"
)

func TestObservations(t *testing.T) {
	m, id := testDatabase(t)
	ctx := context.Background()
	tx, err := m.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	start := time.Now().UTC().Truncate(time.Second)
	received := start
	addr := "1.1.1.1:443"
	calls := 0
	p := probes.New(addr, func(context.Context, string, time.Duration) string {
		calls++
		if calls == 2 {
			return "offline"
		}
		return "online"
	})
	nodes := []observer.Target{{Enrolled: &start, Received: &received, Target: probes.Target{ID: id, TCP: addr, Interval: 30, Timeout: 3, Failures: 1}}}
	s := observer.States{}
	batch := observer.Batch{States: s}
	tick := func(sec int, status, tcp string) {
		now := start.Add(time.Duration(sec) * time.Second)
		observer.Poll(ctx, p, append(nodes, nodes...), now)
		batch.Update(nodes, p, start, now)
		if err := batch.Save(ctx, tx); err != nil {
			t.Fatal(err)
		}
		if s[observer.Key{Node: id, Source: "heartbeat", Target: ""}].Status != status || s[observer.Key{Node: id, Source: "tcp", Target: addr}].Status != tcp {
			t.Fatalf("%d: %v", sec, s)
		}
	}
	tick(0, "online", "online")
	tick(30, "online", "offline")
	tick(44, "online", "offline")
	tick(45, "unstable", "offline")
	received = start.Add(60 * time.Second)
	tick(60, "online", "online")
	if calls != 3 {
		t.Fatal(calls)
	}
	tick(149, "unstable", "online")
	tick(150, "offline", "online")
	tick(155, "offline", "online")
	batch.Gap(start.Add(155*time.Second), start.Add(200*time.Second))
	if err := batch.Save(ctx, tx); err != nil {
		t.Fatal(err)
	}
	received = start.Add(205 * time.Second)
	tick(205, "online", "online")
	nodes[0].TCP = ""
	tick(210, "online", "disabled")
	delete(s, observer.Key{Node: id, Source: "tcp", Target: addr})
	nodes[0].TCP = addr
	tick(215, "online", "online")
	rows, err := tx.Query(ctx, `SELECT source||'.'||action FROM event_outbox WHERE node_id=$1 ORDER BY seq`, id)
	if err != nil {
		t.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(got) != 4 {
		t.Fatal(got, err)
	}
	for i, want := range []string{"tcp.open", "tcp.recovered", "heartbeat.open", "heartbeat.recovered"} {
		if got[i] != want {
			t.Fatal(got)
		}
	}
	var ok bool
	if err := tx.QueryRow(ctx, `SELECT detected-effective=interval '60 seconds' FROM event_outbox WHERE source='heartbeat' AND action='open' AND node_id=$1`, id).Scan(&ok); err != nil || !ok {
		t.Fatal(err)
	}
}
