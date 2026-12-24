package telemetry

import (
	"math"
	"strings"
	"unicode"

	pb "github.com/NodesMonitor/monitoring/gen/agent/v1"
)

func validText(v string, limit int) bool {
	return len(v) <= limit && strings.IndexFunc(v, unicode.IsControl) < 0
}

func validCounters(c *pb.Counters) bool {
	if c == nil || c.InputBytes == nil || c.OutputBytes == nil {
		return false
	}
	if c.ElapsedMs == nil {
		return c.InputDeltaBytes == nil && c.OutputDeltaBytes == nil
	}
	return *c.ElapsedMs > 0 && c.InputDeltaBytes != nil && c.OutputDeltaBytes != nil &&
		*c.InputDeltaBytes <= *c.InputBytes && *c.OutputDeltaBytes <= *c.OutputBytes
}

func validResources(s *pb.Sample) bool {
	if s.GetSwapTotalBytes() > math.MaxInt64 || s.GetSwapUsedBytes() > s.GetSwapTotalBytes() ||
		(s.SwapUsedBytes != nil && s.SwapTotalBytes == nil) || (len(s.LoadAverage) != 0 && len(s.LoadAverage) != 3) {
		return false
	}
	for _, v := range s.LoadAverage {
		if !(v >= 0 && v <= math.MaxFloat64) {
			return false
		}
	}
	if sys := s.System; sys != nil && (!validText(sys.Os, 256) || !validText(sys.Kernel, 256) || !validText(sys.Architecture, 32) || !validText(sys.CpuModel, 256)) {
		return false
	}
	if a := s.AgentUsage; a != nil && (!(a.GetCpuPercent() >= 0 && a.GetCpuPercent() <= math.MaxFloat64) || (a.Traffic != nil && !validCounters(a.Traffic))) {
		return false
	}
	if a := s.AgentUsage; a != nil && a.BufferLimitBytes != nil && (a.GetBufferLimitBytes() == 0 || a.GetBufferBytes() > a.GetBufferLimitBytes()) {
		return false
	}
	if len(s.Interfaces) > 64 || len(s.Disks.GetDevices()) > 64 || len(s.Disks.GetFilesystems()) > 64 {
		return false
	}
	names := map[string]bool{}
	indices := map[uint32]bool{}
	for _, v := range s.Interfaces {
		if v.GetName() == "" || names[v.Name] || !validText(v.Name, 64) || v.Index == 0 || indices[v.Index] || !validCounters(v.Traffic) {
			return false
		}
		names[v.Name], indices[v.Index] = true, true
	}
	if s.Disks == nil {
		return true
	}
	if s.Disks.MeasuredUnixMs <= 0 || s.Disks.MeasuredUnixMs >= 253402300800000 {
		return false
	}
	clear(names)
	for _, v := range s.Disks.Devices {
		if v.GetName() == "" || names[v.Name] || !validText(v.Name, 128) || !validCounters(v.Io) {
			return false
		}
		names[v.Name] = true
	}
	clear(names)
	for _, v := range s.Disks.Filesystems {
		if !strings.HasPrefix(v.GetMount(), "/") || names[v.Mount] || !validText(v.Mount, 512) || !validText(v.Type, 64) ||
			v.GetTotalBytes() == 0 || v.UsedBytes == nil || v.AvailableBytes == nil || *v.UsedBytes > *v.TotalBytes || *v.AvailableBytes > *v.TotalBytes-*v.UsedBytes {
			return false
		}
		names[v.Mount] = true
	}
	return true
}

func valid(s *pb.Sample) bool {
	return s != nil && s.NodeId != "" && len(s.SessionId) > 0 && len(s.SessionId) <= 64 &&
		s.Sequence > 0 && s.Sequence <= math.MaxInt64 && s.MeasuredUnixMs > 0 && s.MeasuredUnixMs < 253402300800000 &&
		len(s.AgentVersion) > 0 && len(s.AgentVersion) <= 64 && len(s.HelperVersion) <= 64 &&
		s.GetCpuPercent() >= 0 && s.GetCpuPercent() <= 100 && s.GetRamTotalBytes() <= math.MaxInt64 &&
		s.GetRamUsedBytes() <= math.MaxInt64 && (s.RamTotalBytes == nil || s.GetRamUsedBytes() <= s.GetRamTotalBytes()) &&
		s.GetUptimeSeconds() <= math.MaxInt64 && validResources(s)
}
