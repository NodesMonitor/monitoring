package observer

import (
	"testing"
	"time"

	"github.com/NodesMonitor/monitoring/internal/probes"
)

func TestHeartbeatIncidentAcrossGap(t *testing.T) {
	start := time.Unix(1000, 0)
	at := func(sec int) time.Time { return start.Add(time.Duration(sec) * time.Second) }
	received := start
	nodes := []Target{{Target: probes.Target{ID: "n"}, Enrolled: &start, Received: &received}}
	b := Batch{States: States{}}
	k := Key{Node: "n", Source: "heartbeat"}
	for _, step := range []struct {
		sec     int
		status  string
		changes int
	}{
		{0, "online", 1}, {44, "online", 1}, {45, "unstable", 2}, {89, "unstable", 2}, {90, "offline", 3}, {95, "offline", 3},
	} {
		b.Update(nodes, nil, start, at(step.sec))
		if b.States[k].Status != step.status || len(b.changes) != step.changes {
			t.Fatalf("%ds: %+v", step.sec, b)
		}
	}
	opened := b.changes[2]
	if opened.action != "open" || opened.eventID == "" || !opened.observation.Since.Equal(at(30)) || !opened.detected.Equal(at(90)) {
		t.Fatal(opened)
	}
	b.Gap(at(95), at(120))
	b.Update(nodes, nil, at(120), at(120))
	if b.States[k].Status != "unknown" || b.States[k].Incident != opened.eventID || len(b.changes) != 4 || b.changes[3].action != "" {
		t.Fatal(b)
	}
	received = at(125)
	b.Update(nodes, nil, at(120), received)
	if len(b.changes) != 5 || b.changes[4].action != "recovered" || b.changes[4].eventID != opened.eventID || b.States[k].Incident != "" {
		t.Fatal(b)
	}
}

func TestRemovalOnlyClosesAffectedPort(t *testing.T) {
	a, b := Key{"n", "tcp", "a"}, Key{"n", "tcp", "b"}
	batch := Batch{States: States{}}
	now := time.Unix(1000, 0)
	for _, k := range []Key{a, b} {
		batch.record(k, "offline", now, now)
	}
	first, second := batch.States[a].Incident, batch.States[b].Incident
	batch.record(a, "disabled", now, now)
	batch.record(a, "disabled", now, now)
	if first == "" || second == first || len(batch.changes) != 3 || batch.changes[2].action != "disabled" || batch.changes[2].eventID != first || batch.States[b].Incident != second {
		t.Fatal(batch)
	}
}

func TestOldSampleCannotStartNewEnrollment(t *testing.T) {
	start := time.Unix(1000, 0)
	old := start.Add(-time.Minute)
	b := Batch{States: States{}}
	b.Update([]Target{{Target: probes.Target{ID: "n"}, Enrolled: &start, Received: &old}}, nil, start, start.Add(time.Minute))
	if len(b.changes) != 0 {
		t.Fatal(b)
	}
}
