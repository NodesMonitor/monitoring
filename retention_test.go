package main

import (
	"context"
	"testing"
	"time"

	pb "github.com/NodesMonitor/monitoring/gen/agent/v1"
	"github.com/NodesMonitor/monitoring/internal/queries"
	"github.com/NodesMonitor/monitoring/internal/storage"
)

func TestHistoryTiers(t *testing.T) {
	const day = 24 * time.Hour
	m, id := testDatabase(t)
	ctx := context.Background()
	start := time.Date(2010, 1, 1, 0, 0, 0, 0, time.UTC)
	put := func(seq uint64, at time.Time, cpu float64, delta, ms uint64) {
		c := &pb.Counters{InputBytes: &delta, OutputBytes: new(uint64), InputDeltaBytes: &delta, OutputDeltaBytes: new(uint64), ElapsedMs: &ms}
		s := &pb.Sample{NodeId: id, SessionId: "test", Sequence: seq, AgentVersion: "test", MeasuredUnixMs: at.UnixMilli(), Historical: true,
			CpuPercent: &cpu, RamTotalBytes: new(uint64(100)), RamUsedBytes: new(uint64(40)), SwapTotalBytes: new(uint64),
			AgentUsage:  &pb.AgentUsage{BufferBytes: new((seq - 1) * 4096), BufferSamples: new(seq - 1), BufferWritable: new(true)},
			LoadAverage: []float64{1, 2, 3}, Interfaces: []*pb.Interface{{Name: "ens3", Index: 2, Traffic: c}},
			Disks: &pb.DiskSample{MeasuredUnixMs: at.UnixMilli(), Devices: []*pb.Device{{Name: "vda", Io: c}},
				Filesystems: []*pb.Filesystem{{Mount: "/", Type: "ext4", UsedBytes: new(uint64(2)), TotalBytes: new(uint64(8)), AvailableBytes: new(uint64(5))}}}}
		if dup, err := storage.Save(ctx, m.db, s, start); err != nil || dup {
			t.Fatal(err, dup)
		}
	}
	put(1, start, 10, 100, 10000)
	put(2, start.Add(30*time.Second), 40, 600, 30000)
	check := func(days, tier, n int, wantCPU, wantRate float64) {
		t.Helper()
		if _, err := storage.Maintain(ctx, m.db, start.Add(time.Duration(days)*day)); err != nil {
			t.Fatal(err)
		}
		var observed int
		var low, high, cpu, network, disk, fill float64
		err := m.db.QueryRow(ctx, `SELECT sum(observations) FILTER(WHERE metric='packet'),
    min(low) FILTER(WHERE metric='cpu'),max(high) FILTER(WHERE metric='cpu'),
    sum(numerator) FILTER(WHERE metric='cpu')/sum(weight) FILTER(WHERE metric='cpu'),
    sum(numerator) FILTER(WHERE metric='rx')/sum(weight) FILTER(WHERE metric='rx'),
    sum(numerator) FILTER(WHERE metric='read')/sum(weight) FILTER(WHERE metric='read'),
    min(low) FILTER(WHERE metric='disk')
    FROM history_values WHERE node_id=$1 AND minutes=$2`, id, tier).Scan(&observed, &low, &high, &cpu, &network, &disk, &fill)
		if err != nil || observed != n || low != 10 || high != 40 || cpu != wantCPU || network != wantRate || disk != wantRate || fill != 25 {
			t.Fatalf("tier %d: %v count=%d cpu %v..%v mean %v net %v disk %v fill %v", tier, err, observed, low, high, cpu, network, disk, fill)
		}
		var others int
		if err = m.db.QueryRow(ctx, "SELECT count(*) FROM history_values WHERE node_id=$1 AND (minutes<>$2 OR metric='swap')", id, tier).Scan(&others); err != nil || others != 0 {
			t.Fatal(others, err)
		}
	}
	check(1, 0, 2, 25, 17.5)
	// Simulate a partial write in a transaction that cannot affect other tests.
	tx, err := m.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `CREATE FUNCTION pg_temp.skip_cpu() RETURNS trigger LANGUAGE plpgsql AS $$
	 BEGIN IF NEW.metric='cpu' THEN RETURN NULL; END IF; RETURN NEW; END $$;
	 CREATE TRIGGER skip_cpu BEFORE INSERT ON metric_rollups FOR EACH ROW EXECUTE FUNCTION pg_temp.skip_cpu()`); err != nil {
		t.Fatal(err)
	}
	if _, err = storage.Compact(ctx, tx, start.Add(2*day)); err == nil || err.Error() != "incomplete rollup" {
		t.Fatalf("expected partial write failure: %v", err)
	}
	var left int
	if err = tx.QueryRow(ctx, "SELECT count(*) FROM samples WHERE node_id=$1", id).Scan(&left); err != nil || left != 2 {
		t.Fatal(left, err)
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	check(2, 5, 2, 25, 17.5)
	put(3, start.Add(time.Minute), 10, 300, 10000)
	check(3, 5, 3, 20, 20)
	check(8, 15, 3, 20, 20)
	check(31, 60, 3, 20, 20)
	queue, err := queries.ReadHistory(ctx, m.db, id, windows["90d"].minutes, windows["90d"].slots, metricGroups["agent"], start.Add(31*day))
	if err != nil || len(queue.Series) != 2 || queue.Series[0].Metric != "buffer_bytes" || queue.Series[0].Points[235] == nil || *queue.Series[0].Points[235] != (queries.IntervalStats{Average: 4096, Low: 0, High: 8192, Count: 3}) || queue.Series[1].Points[235].Average != 1 {
		t.Fatalf("archived queue stats: %v %v", queue, err)
	}
	h, err := queries.ReadHistory(ctx, m.db, id, windows["90d"].minutes, windows["90d"].slots, metricGroups["network"], start.Add(31*day))
	if err != nil || len(h.Series) != 2 || h.Series[0].Resource != "ens3" || h.Series[0].Points[235] == nil || *h.Series[0].Points[235] != (queries.IntervalStats{Average: 20, Low: 10, High: 30, Count: 3}) {
		t.Fatalf("archived rates: %v %v", h, err)
	}
	check(365, 60, 3, 20, 20)
	if _, err := storage.Maintain(ctx, m.db, start.Add(366*day)); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := m.db.QueryRow(ctx, "SELECT count(*) FROM history_values WHERE node_id=$1", id).Scan(&count); err != nil || count != 0 {
		t.Fatal(count, err)
	}
}
