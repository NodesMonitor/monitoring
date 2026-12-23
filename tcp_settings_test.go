package main

import (
	"context"
	"testing"
	"time"
)

func TestTCPPolicy(t *testing.T) {
	a, b := "1.1.1.1:443", "1.1.1.1:8443"
	n := target{ID: "test", Peer: "1.1.1.1", TCP: a, Extra: []string{b}, Interval: 60, Timeout: 2, Failures: 3}
	if n.permitted("1.0.0.1:443", "") || n.permitted("127.0.0.1:443", "127.0.0.1:443") {
		t.Fatal("unapproved address")
	}
	count := 0
	p := probes{"", map[key]probeResult{}, func(_ context.Context, addr string, d time.Duration) string {
		if d != 2*time.Second {
			t.Errorf("timeout %v", d)
		}
		if addr == a {
			return "online"
		}
		count++
		if count == 1 || count == 5 {
			return "online"
		}
		return "offline"
	}}
	start := time.Now()
	for _, tc := range []struct {
		sec  int
		want string
	}{{0, "online"}, {59, "online"}, {60, "unstable"}, {90, "unstable"}, {120, "unstable"}, {180, "offline"}, {240, "online"}} {
		p.poll(context.Background(), []target{n, n}, start.Add(time.Duration(tc.sec)*time.Second))
		if p.results[key{n.ID, "tcp", a}].status != "online" || p.results[key{n.ID, "tcp", b}].status != tc.want {
			t.Fatal(tc, p.results)
		}
	}
	if count != 5 {
		t.Fatal(count)
	}
	n.Peer = "1.0.0.1"
	p.poll(context.Background(), []target{n}, start.Add(300*time.Second))
	if len(p.results) != 0 {
		t.Fatal("stale authorization")
	}
}

func TestSeparatePortIncidents(t *testing.T) {
	m, id := testDatabase(t)
	ctx := context.Background()
	tx, err := m.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	a, b := "1.1.1.1:443", "1.1.1.1:8443"
	n := target{ID: id, Peer: "1.1.1.1", TCP: a, Extra: []string{b}, Interval: 30, Timeout: 1, Failures: 2}
	start := time.Now().UTC()
	states := states{}
	p := probes{"", map[key]probeResult{}, func(_ context.Context, addr string, _ time.Duration) string { return "offline" }}
	tick := func(sec int) {
		now := start.Add(time.Duration(sec) * time.Second)
		p.poll(ctx, []target{n}, now)
		if err := states.update(ctx, tx, []target{n}, &p, start, now); err != nil {
			t.Fatal(err)
		}
	}
	tick(0)
	tick(5)
	if states[key{id, "tcp", a}].Incident != "" {
		t.Fatal("premature incident")
	}
	tick(30)
	tick(60)
	first, second := states[key{id, "tcp", a}].Incident, states[key{id, "tcp", b}].Incident
	if first == "" || second == "" || first == second {
		t.Fatal("per-port incident missing")
	}
	n.Extra = nil
	tick(65)
	p.check = func(context.Context, string, time.Duration) string { return "online" }
	tick(90)
	var opened, recovered, disabled int
	err = tx.QueryRow(ctx, `SELECT count(*) FILTER(WHERE action='open'),count(*) FILTER(WHERE action='recovered' AND target=$2),count(*) FILTER(WHERE action='disabled' AND target=$3) FROM event_outbox WHERE node_id=$1`, id, a, b).Scan(&opened, &recovered, &disabled)
	if err != nil || opened != 2 || recovered != 1 || disabled != 1 {
		t.Fatal(opened, recovered, disabled, err)
	}
}

func TestTCPOverlap(t *testing.T) {
	start := time.Unix(4000, 0)
	at := func(n int) time.Time { return start.Add(time.Duration(n) * time.Second) }
	rows := []change{
		{Target: "b", Since: at(50), Status: "online"},
		{Target: "a", Since: at(40), Status: "disabled"},
		{Target: "b", Since: at(30), Status: "offline"},
		{Target: "a", Since: at(20), Status: "offline"},
		{Target: "a", Since: at(0), Status: "online"},
		{Target: "b", Since: at(0), Status: "online"},
	}
	s := summarize(mergeTCP(rows), start, at(60))
	if s.Known != 60 || s.Down != 30 || s.Failures != 1 || *s.Percent != 50 {
		t.Fatalf("%+v", s)
	}
	rows = []change{{Target: "a", Since: at(40), Status: "offline"}, {Target: "a", Since: at(30), Status: "unknown"}, {Target: "a", Since: at(20), Status: "offline"}}
	s = summarize(mergeTCP(rows), start, at(60))
	if s.Failures != 1 || s.Down != 30 {
		t.Fatal("observation gap duplicated an outage")
	}
}
