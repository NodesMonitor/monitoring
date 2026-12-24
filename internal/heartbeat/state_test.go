package heartbeat

import (
	"testing"
	"time"
)

func TestState(t *testing.T) {
	start := time.Unix(1000, 0)
	for _, tc := range []struct {
		age  time.Duration
		want string
	}{{0, "online"}, {45*time.Second - 1, "online"}, {45 * time.Second, "unstable"}, {90*time.Second - 1, "unstable"}, {90 * time.Second, "offline"}} {
		if got := State(start, start, start.Add(tc.age)); got != tc.want {
			t.Errorf("%v: %s", tc.age, got)
		}
	}
	if State(time.Time{}, start, start) != "waiting" || State(start, start.Add(time.Second), start.Add(time.Hour)) != "unknown" {
		t.Fatal("invalid observation gap")
	}
}
