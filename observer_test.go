package main

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestTCPConnection(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	defer listener.Close()
	if dialTCP(context.Background(), addr, time.Second) != "online" {
		t.Fatal("expected open port")
	}
	listener.Close()
	if dialTCP(context.Background(), addr, time.Second) != "offline" {
		t.Fatal("expected closed port")
	}
}

func TestAllowedProbes(t *testing.T) {
	for _, bad := range []string{"127.0.0.1:80", "[::1]:80", "[::ffff:7f00:1]:80", "[64:ff9b::a00:1]:80", "10.0.0.2:443", "169.254.169.254:80", "172.16.0.2:90", "192.168.10.3:90", "redis:6379", "100.64.0.1:90", "[fc00::1]:90", "[fe80::1%eth0]:80", "198.18.0.1:33", "192.0.2.1:443", "1.1.1.1:0"} {
		if permitted(bad, bad) {
			t.Fatal(bad)
		}
	}
	if permitted("1.1.1.1:80", "1.1.1.1:443") || !permitted("[2606:4700:4700::1111]:443", "[2606:4700:4700::1111]:443") {
		t.Fatal("allowlist")
	}
}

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
	p := &probes{addr, map[key]probeResult{}, func(context.Context, string, time.Duration) string {
		calls++
		if calls == 2 {
			return "offline"
		}
		return "online"
	}}
	nodes := []target{{ID: id, Enrolled: &start, TCP: addr, Received: &received, Interval: 30, Timeout: 3, Failures: 1}}
	s := states{}
	tick := func(sec int, status, tcp string) {
		now := start.Add(time.Duration(sec) * time.Second)
		p.poll(ctx, append(nodes, nodes...), now)
		if err := s.update(ctx, tx, nodes, p, start, now); err != nil {
			t.Fatal(err)
		}
		if s[key{id, "heartbeat", ""}].Status != status || s[key{id, "tcp", addr}].Status != tcp {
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
	h := key{id, "heartbeat", ""}
	if err := s.record(ctx, tx, h, "", "unknown", start.Add(155*time.Second), start.Add(200*time.Second)); err != nil {
		t.Fatal(err)
	}
	received = start.Add(205 * time.Second)
	tick(205, "online", "online")
	nodes[0].TCP = ""
	tick(210, "online", "disabled")
	delete(s, key{id, "tcp", addr})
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
