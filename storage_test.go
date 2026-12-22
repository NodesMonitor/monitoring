package main

import (
	pb "github.com/NodesMonitor/monitoring/gen/agent/v1"
	"testing"
	"time"
)

func TestState(t *testing.T) {
	start := time.Unix(1000, 0)
	for _, tc := range []struct {
		age  time.Duration
		want string
	}{{0, "online"}, {45*time.Second - 1, "online"}, {45 * time.Second, "unstable"}, {90*time.Second - 1, "unstable"}, {90 * time.Second, "offline"}} {
		if got := state(start, start, start.Add(tc.age)); got != tc.want {
			t.Errorf("%v: %s", tc.age, got)
		}
	}
	if state(time.Time{}, start, start) != "waiting" || state(start, start.Add(time.Second), start.Add(time.Hour)) != "unknown" {
		t.Fatal("invalid observation gap")
	}
}

func TestMissingCollectorsStillSendHeartbeat(t *testing.T) {
	s := &pb.Sample{NodeId: "node", SessionId: "session", Sequence: 1, MeasuredUnixMs: 1, AgentVersion: "test"}
	if !valid(s) {
		t.Fatal("missing values rejected")
	}
	bad := 101.0
	s.CpuPercent = &bad
	if valid(s) {
		t.Fatal("invalid CPU")
	}
}
