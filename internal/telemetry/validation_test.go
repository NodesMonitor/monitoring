package telemetry

import (
	pb "github.com/NodesMonitor/monitoring/gen/agent/v1"
	"testing"
)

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
