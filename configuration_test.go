package main

import (
	"bytes"
	"context"
	"testing"
	"time"

	pb "github.com/NodesMonitor/monitoring/gen/backend/v1"
	"github.com/NodesMonitor/monitoring/internal/control"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type configSource struct {
	reply *pb.ConfigurationReply
	want  []byte
	t     *testing.T
}

func (s *configSource) Read(ctx context.Context, r *pb.ConfigurationRequest, _ ...grpc.CallOption) (*pb.ConfigurationReply, error) {
	md, _ := metadata.FromOutgoingContext(ctx)
	if len(md.Get("nm-control-bin")) != 1 || !bytes.Equal(r.Revision, s.want) {
		s.t.Fatal("revision or credential missing")
	}
	if s.reply == nil {
		return nil, context.DeadlineExceeded
	}
	return s.reply, nil
}

func TestSnapshotRestart(t *testing.T) {
	m, id := testDatabase(t)
	ctx := context.Background()
	// A single connection keeps temporary tables private to this test.
	cfg := m.db.Config()
	cfg.MaxConns = 1
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, table := range []string{"active_rules", "event_outbox", "configuration", "latest"} {
		if _, err = db.Exec(ctx, "CREATE TEMP TABLE "+table+" (LIKE monitoring."+table+" INCLUDING ALL)"); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now()
	source := &configSource{t: t}
	open := func() *control.Cache {
		c, e := control.New(ctx, db, source, "test-credential-for-isolated-database")
		if e != nil {
			t.Fatal(e)
		}
		return c
	}
	c := open()
	rev := bytes.Repeat([]byte{1}, 32)
	next := bytes.Repeat([]byte{2}, 32)
	node := &pb.ObservationTarget{NodeId: id, EnrolledUnixUs: new(now.UnixMicro()), IntervalSeconds: 30, TimeoutSeconds: 3, Failures: 3}
	rule := &pb.ThresholdRule{NodeId: id, Source: "cpu", ThresholdPercent: 92, Revision: id}
	source.reply = &pb.ConfigurationReply{Revision: rev, Snapshot: &pb.Snapshot{Nodes: []*pb.ObservationTarget{node}, Rules: []*pb.ThresholdRule{rule}}}
	if err = c.Refresh(ctx, now); err != nil {
		t.Fatal(err)
	}
	source.want = rev
	c = open()
	if s, ok := c.Current(now); ok || len(s.Nodes) != 1 {
		t.Fatal("bad restore")
	}
	source.reply = nil
	if err = c.Refresh(ctx, now); err == nil {
		t.Fatal("ignored outage")
	}
	source.reply = &pb.ConfigurationReply{Revision: next}
	if err = c.Refresh(ctx, now); err == nil {
		t.Fatal("accepted incomplete response")
	}
	source.reply = &pb.ConfigurationReply{Revision: rev}
	if err = c.Refresh(ctx, now); err != nil {
		t.Fatal(err)
	}
	if s, ok := c.Current(now); !ok || len(s.Nodes) != 1 {
		t.Fatal("missing confirmation")
	}
	if _, err = db.Exec(ctx, "UPDATE active_rules SET resources=jsonb_build_object('', jsonb_build_object('incident', $1::text))", id); err != nil {
		t.Fatal(err)
	}
	source.reply = &pb.ConfigurationReply{Revision: next, Snapshot: &pb.Snapshot{}}
	if err = c.Refresh(ctx, now); err != nil {
		t.Fatal(err)
	}
	var disabled int
	if err = db.QueryRow(ctx, "SELECT count(*) FROM event_outbox WHERE action='disabled'").Scan(&disabled); err != nil || disabled != 1 {
		t.Fatal(disabled, err)
	}
	if s, _ := open().Current(now); s == nil || len(s.Nodes) != 0 {
		t.Fatal("empty snapshot was not persisted")
	}
}
