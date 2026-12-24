package availability

import (
	"testing"
	"time"
)

func TestIntervals(t *testing.T) {
	start := time.Unix(1000, 0)
	at := func(n int) time.Time { return start.Add(time.Duration(n) * time.Second) }
	rows := []Change{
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

func TestTCPOverlap(t *testing.T) {
	start := time.Unix(4000, 0)
	at := func(n int) time.Time { return start.Add(time.Duration(n) * time.Second) }
	rows := []Change{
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
	rows = []Change{{Target: "a", Since: at(40), Status: "offline"}, {Target: "a", Since: at(30), Status: "unknown"}, {Target: "a", Since: at(20), Status: "offline"}}
	s = summarize(mergeTCP(rows), start, at(60))
	if s.Failures != 1 || s.Down != 30 {
		t.Fatal("observation gap duplicated an outage")
	}
}
