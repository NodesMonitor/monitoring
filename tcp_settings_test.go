package main

import (
	"context"
	"testing"
	"time"

	"github.com/NodesMonitor/monitoring/internal/observer"
	"github.com/NodesMonitor/monitoring/internal/probes"
)

func TestSeparatePortIncidents(t *testing.T) {
	m, id := testDatabase(t)
	ctx := context.Background()
	tx, err := m.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	a, b := "1.1.1.1:443", "1.1.1.1:8443"
	n := observer.Target{Target: probes.Target{ID: id, Peer: "1.1.1.1", TCP: a, Extra: []string{b}, Interval: 30, Timeout: 1, Failures: 2}}
	start := time.Now().UTC()
	states := observer.States{}
	batch := observer.Batch{States: states}
	fail := true
	p := probes.New("", func(_ context.Context, addr string, _ time.Duration) string {
		if fail {
			return "offline"
		}
		return "online"
	})
	tick := func(sec int) {
		now := start.Add(time.Duration(sec) * time.Second)
		observer.Poll(ctx, p, []observer.Target{n}, now)
		batch.Update([]observer.Target{n}, p, start, now)
		if err := batch.Save(ctx, tx); err != nil {
			t.Fatal(err)
		}
	}
	tick(0)
	tick(5)
	if states[observer.Key{Node: id, Source: "tcp", Target: a}].Incident != "" {
		t.Fatal("premature incident")
	}
	tick(30)
	tick(60)
	first, second := states[observer.Key{Node: id, Source: "tcp", Target: a}].Incident, states[observer.Key{Node: id, Source: "tcp", Target: b}].Incident
	if first == "" || second == "" || first == second {
		t.Fatal("per-port incident missing")
	}
	n.Extra = nil
	tick(65)
	fail = false
	tick(90)
	var opened, recovered, disabled int
	err = tx.QueryRow(ctx, `SELECT count(*) FILTER(WHERE action='open'),count(*) FILTER(WHERE action='recovered' AND target=$2),count(*) FILTER(WHERE action='disabled' AND target=$3) FROM event_outbox WHERE node_id=$1`, id, a, b).Scan(&opened, &recovered, &disabled)
	if err != nil || opened != 2 || recovered != 1 || disabled != 1 {
		t.Fatal(opened, recovered, disabled, err)
	}
}
