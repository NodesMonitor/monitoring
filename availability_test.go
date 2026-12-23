package main

import (
	"context"
	"testing"
	"time"
)

func TestIntervals(t *testing.T) {
	start := time.Unix(1000, 0)
	at := func(n int) time.Time { return start.Add(time.Duration(n) * time.Second) }
	rows := []change{
		{Status: "online", Since: at(180)},
		{Status: "offline", Since: at(120), Incident: "a"},
		{Status: "unstable", Since: at(135)},
		{Status: "online", Since: at(90)},
		{Status: "unknown", Since: at(60)},
		{Status: "unstable", Since: at(45)},
		{Status: "online", Since: at(-15)},
	}
	s := summarize(rows, start, at(210))
	if s.Known != 180 || s.Down != 60 || s.Failures != 1 || *s.Mean != 60 || *s.Longest != 60 || s.Streak != 30 || *s.Percent < 66.66 || *s.Percent >= 66.67 {
		t.Fatalf("%+v", s)
	}
	s = summarize(rows, at(140), at(210))
	if s.Down != 40 || s.Known != 70 || *s.Mean != 40 || !s.Last.Equal(at(140)) {
		t.Fatal(s)
	}
	s = summarize(rows[1:], at(110), at(170))
	if s.Down != 50 || s.Mean != nil || s.Streak != 0 {
		t.Fatal(s)
	}
	s = summarize(nil, at(110), at(170))
	if s.Percent != nil || s.Coverage != 0 || s.Last != nil {
		t.Fatal(s)
	}
}

func TestAvailabilityScopeAndWeight(t *testing.T) {
	m, id := testDatabase(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	var other string
	if err := m.db.QueryRow(ctx, "SELECT gen_random_uuid()::text").Scan(&other); err != nil {
		t.Fatal(err)
	}
	_, err := m.db.Exec(ctx, `INSERT INTO observations(node_id,source,status,target,since,detected_at,incident_id)
 VALUES ($1,'heartbeat','online','',$3::timestamptz-interval '2 hours',$3::timestamptz-interval '2 hours',NULL),
 ($2,'heartbeat','offline','',$3::timestamptz-interval '15 minutes',$3::timestamptz-interval '14 minutes',gen_random_uuid())`, id, other, now)
	if err != nil {
		t.Fatal(err)
	}
	defer m.db.Exec(ctx, "DELETE FROM observations WHERE node_id IN ($1,$2)", id, other)
	r, err := m.report(ctx, []string{id, other}, time.Hour, now)
	if err != nil || r.Fleet["heartbeat"].Percent == nil || *r.Fleet["heartbeat"].Percent != 80 || r.Fleet["heartbeat"].Coverage != 62.5 || r.Fleet["tcp"].Percent != nil {
		t.Fatalf("%+v %v", r, err)
	}
	r, err = m.report(ctx, []string{id}, time.Hour, now)
	if err != nil || len(r.Nodes) != 1 || r.Nodes[other] != nil || *r.Nodes[id]["heartbeat"].Percent != 100 {
		t.Fatal(r, err)
	}
	last := now.Add(-time.Minute)
	m.checked.Store(&last)
	r, err = m.report(ctx, []string{id}, time.Hour, now)
	if err != nil || r.Nodes[id]["heartbeat"].Known != 3540 || r.Nodes[id]["heartbeat"].Status != "unknown" || m.liveStatus(now.Add(-2*time.Minute), now) != "unknown" {
		t.Fatal("gap reported as observed", r, err)
	}
}
