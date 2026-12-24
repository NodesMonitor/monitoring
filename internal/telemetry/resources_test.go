package telemetry

import (
	pb "github.com/NodesMonitor/monitoring/gen/agent/v1"
	"math"
	"testing"
)

func TestResourceValidation(t *testing.T) {
	zero, one := uint64(0), uint64(1)
	c := &pb.Counters{InputBytes: &zero, OutputBytes: &one}
	nic := &pb.Interface{Name: "ens3", Index: 2, Traffic: c}
	if !validResources(&pb.Sample{Interfaces: []*pb.Interface{nic}, SwapTotalBytes: &zero, SwapUsedBytes: &zero}) {
		t.Fatal("valid zero")
	}
	for i, s := range []*pb.Sample{
		{LoadAverage: []float64{1, 2}},
		{LoadAverage: []float64{0, math.NaN(), 0}},
		{SwapTotalBytes: &zero, SwapUsedBytes: &one},
		{Interfaces: []*pb.Interface{nic, nic}},
		{AgentUsage: &pb.AgentUsage{CpuPercent: new(math.Inf(1))}},
		{Disks: &pb.DiskSample{MeasuredUnixMs: 1, Filesystems: []*pb.Filesystem{{Mount: "/", TotalBytes: &one, UsedBytes: &one, AvailableBytes: &one}}}},
	} {
		if validResources(s) {
			t.Errorf("accepted %d", i)
		}
	}
	c.ElapsedMs = &one
	if validCounters(c) {
		t.Fatal("missing deltas")
	}
	c.InputDeltaBytes, c.OutputDeltaBytes = &zero, &one
	if !validCounters(c) {
		t.Fatal("valid counters")
	}
	c.InputDeltaBytes = &one
	if validCounters(c) {
		t.Fatal("impossible delta")
	}
}
