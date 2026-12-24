package thresholds

import (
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
