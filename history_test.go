package main

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	pb "github.com/NodesMonitor/monitoring/gen/agent/v1"
	"github.com/NodesMonitor/monitoring/internal/queries"
	"github.com/NodesMonitor/monitoring/internal/storage"
)

func TestHistoryGapsAndAccess(t *testing.T) {
	m, id := testDatabase(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Minute).Add(20 * time.Second)
	for i, offset := range []int{-120, -110, 0, 50} {
		value := float64(10 * i)
		s := &pb.Sample{NodeId: id, SessionId: "test", Sequence: uint64(i + 1), AgentVersion: "test", MeasuredUnixMs: now.Add(time.Duration(offset) * time.Second).UnixMilli(), CpuPercent: &value}
		if _, err := storage.Save(ctx, m.db, s, now); err != nil {
			t.Fatal(err)
		}
	}
	h, err := queries.ReadHistory(ctx, m.db, id, windows["1h"].minutes, windows["1h"].slots, metricGroups["memory"], now)
	if err != nil || len(h.Series) != 1 || len(h.Series[0].Points) != 60 || !h.Start.Equal(now.Truncate(time.Minute).Add(-59*time.Minute)) {
		t.Fatal(h, err)
	}
	p := h.Series[0].Points
	sparks, err := queries.Sparks(ctx, m.db, []string{id}, now)
	if err != nil || sparks[id] == nil || sparks[id].CPU[29] == nil || *sparks[id].CPU[29] != 20 || sparks[id].RAM[29] != nil || sparks[id].CPU[27] != nil {
		t.Fatal(sparks, err)
	}
	hidden, err := queries.Sparks(ctx, m.db, []string{"00000000-0000-0000-0000-000000000001"}, now)
	if err != nil || len(hidden) != 0 {
		t.Fatal(hidden, err)
	}
	if p[57] == nil || *p[57] != (queries.IntervalStats{Average: 5, Low: 0, High: 10, Count: 2}) || p[58] != nil || p[59] == nil || p[59].Average != 20 {
		t.Fatal(p)
	}
	for k, w := range windows {
		if w.slots > 365 || w.slots < 60 {
			t.Fatal(k)
		}
		other, err := queries.ReadHistory(ctx, m.db, "00000000-0000-0000-0000-000000000001", w.minutes, w.slots, metricGroups["disk"], now)
		if err != nil || len(other.Series) != 0 {
			t.Fatal(other, err)
		}
	}
}

func TestHistoryRejectsBadRequests(t *testing.T) {
	m := monitor{}
	for path, code := range map[string]int{"?period=1h&group=memory": 403, "?period=1h&group=bad": 400, "?period=2y&group=io": 400} {
		w := httptest.NewRecorder()
		m.nodeHistory(w, httptest.NewRequest("GET", "/metrics/id/history"+path, nil))
		if w.Code != code {
			t.Fatal(path, w.Code)
		}
	}
}
