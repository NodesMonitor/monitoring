package control

import (
	"bytes"
	"testing"
	"time"

	pb "github.com/NodesMonitor/monitoring/gen/backend/v1"
)

func TestCachedProbesRequireFreshConfirmation(t *testing.T) {
	c := new(Cache)
	now := time.Unix(1000, 0)
	if snapshot, fresh := c.Current(now); snapshot != nil || fresh {
		t.Fatal("cache should start empty")
	}
	s := &state{reply: &pb.ConfigurationReply{Revision: bytes.Repeat([]byte{1}, 32), Snapshot: &pb.Snapshot{}}}
	c.current.Store(s)
	if snapshot, fresh := c.Current(now); snapshot == nil || fresh {
		t.Fatal("disk cache cannot authorize probes")
	}
	c.current.Store(&state{reply: s.reply, confirmed: now})
	if _, fresh := c.Current(now.Add(11 * time.Second)); !fresh {
		t.Fatal("premature expiration")
	}
	if snapshot, fresh := c.Current(now.Add(12 * time.Second)); snapshot == nil || fresh {
		t.Fatal("stale config")
	}
}
func TestInvalidSnapshot(t *testing.T) {
	n := &pb.ObservationTarget{NodeId: "00000000-0000-0000-0000-000000000001", IntervalSeconds: 30, TimeoutSeconds: 3, Failures: 1}
	if validate(&pb.Snapshot{Nodes: []*pb.ObservationTarget{n}}) != nil {
		t.Fatal("rejected valid node")
	}
	if validate(&pb.Snapshot{Nodes: []*pb.ObservationTarget{n, n}}) == nil {
		t.Fatal("duplicate id")
	}
	n.TimeoutSeconds = 0
	if validate(&pb.Snapshot{Nodes: []*pb.ObservationTarget{n}}) == nil {
		t.Fatal("unbounded timeout")
	}
}
