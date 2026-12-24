package main

import (
	"context"
	"errors"
	"io"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	pb "github.com/NodesMonitor/monitoring/gen/agent/v1"
	common "github.com/NodesMonitor/monitoring/gen/common/v1"
	"github.com/NodesMonitor/monitoring/internal/storage"
	"github.com/NodesMonitor/monitoring/internal/telemetry"
	"google.golang.org/grpc/metadata"
)

var errLoadDisconnect = errors.New("connection lost before receipt")

type loadStream struct {
	ctx        context.Context
	queue      []*pb.Sample
	drop       bool
	duplicates int
}

func (s *loadStream) Context() context.Context { return s.ctx }
func (s *loadStream) Recv() (*pb.Sample, error) {
	if len(s.queue) == 0 {
		return nil, io.EOF
	}
	return s.queue[0], nil
}
func (s *loadStream) Send(r *pb.Receipt) error {
	if s.drop {
		return errLoadDisconnect
	}
	if r.Sequence != s.queue[0].Sequence || r.SessionId != s.queue[0].SessionId {
		return errors.New("wrong receipt")
	}
	if r.Duplicate {
		s.duplicates++
	}
	s.queue = s.queue[1:]
	return nil
}

// TestLoadReplay uses the actual receiver and TimescaleDB, with in-process streams.
// Run on a disposable DB only. No external targets, network transport or auth in the measurement.
func TestLoadReplay(t *testing.T) {
	if os.Getenv("NM_LOAD_NODES") == "" {
		t.Skip("opt in with NM_LOAD_NODES")
	}
	n, err := strconv.Atoi(os.Getenv("NM_LOAD_NODES"))
	if err != nil || n < 1 || n > 1000 {
		t.Fatal("expected 1..1000 nodes")
	}
	m, _ := testDatabase(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", "Bearer test"))
	var ids []string
	if err = m.db.QueryRow(ctx, "SELECT array_agg(gen_random_uuid()::text) FROM generate_series(1,$1::int)", n).Scan(&ids); err != nil {
		t.Fatal(err)
	}
	stamp := time.Now().UTC().Truncate(time.Millisecond)
	var mu sync.Mutex
	var writes []time.Duration
	receiver := telemetry.Receiver{
		Authorize: func(context.Context, *common.Credential) error { return nil },
		OnFresh:   func(context.Context, *common.Credential, *pb.Sample, *pb.Receipt) {},
		Persist: func(c context.Context, s *pb.Sample, received time.Time) (bool, error) {
			start := time.Now()
			duplicate, err := storage.Save(c, m.db, s, received)
			d := time.Since(start)
			mu.Lock()
			writes = append(writes, d)
			mu.Unlock()
			return duplicate, err
		},
	}
	sample := func(id string, seq int) *pb.Sample {
		return &pb.Sample{NodeId: id, SessionId: "load", Sequence: uint64(seq), AgentVersion: "test", MeasuredUnixMs: stamp.Add(time.Duration(seq-7) * 30 * time.Second).UnixMilli(), Historical: seq > 2 && seq < 7}
	}
	streams := make([]*loadStream, n)
	for i, id := range ids {
		streams[i] = &loadStream{ctx: ctx, queue: []*pb.Sample{sample(id, 1), sample(id, 2)}}
	}
	run := func(reconnect bool) time.Duration {
		writes = nil
		start := time.Now()
		var wg sync.WaitGroup
		for _, stream := range streams {
			wg.Add(1)
			go func(s *loadStream) {
				defer wg.Done()
				if !reconnect {
					// Lose the second receipt after a successful database commit.
					first := &loadStream{ctx: ctx, queue: s.queue[:1]}
					if err := receiver.Receive(first); err != nil {
						t.Error(err)
						return
					}
					s.queue = s.queue[1:]
					s.drop = true
					if !errors.Is(receiver.Receive(s), errLoadDisconnect) {
						t.Error("expected disconnect")
					}
					return
				}
				if err := receiver.Receive(s); err != nil {
					t.Error(err)
				}
				if len(s.queue) != 0 || s.duplicates != 1 {
					t.Error("queue did not drain exactly once")
				}
			}(stream)
		}
		wg.Wait()
		elapsed := time.Since(start)
		if t.Failed() {
			t.FailNow()
		}
		slices.Sort(writes)
		t.Logf("reconnect=%t packets=%d elapsed=%v packets/s=%.1f write_p95=%v", reconnect, len(writes), elapsed, float64(len(writes))/elapsed.Seconds(), writes[(len(writes)*95-1)/100])
		return elapsed
	}
	run(false)
	peak := 0
	for i, s := range streams {
		s.drop = false
		s.queue[0].Historical = true
		s.queue = append([]*pb.Sample{sample(ids[i], 7)}, s.queue...)
		for j := 3; j <= 6; j++ {
			s.queue = append(s.queue, sample(ids[i], j))
		}
		peak += len(s.queue)
	}
	recovery := run(true)
	var rows int
	if err := m.db.QueryRow(ctx, "SELECT count(*) FROM samples WHERE node_id=ANY($1::uuid[])", ids).Scan(&rows); err != nil || rows != 7*n {
		t.Fatalf("rows=%d err=%v", rows, err)
	}
	t.Logf("nodes=%d pending=%d -> %d -> 0 recovery=%v unique=%d", n, n, peak, recovery, rows)
}
