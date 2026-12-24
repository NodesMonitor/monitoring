package telemetry

import (
	"context"
	"io"
	"testing"
	"time"

	pb "github.com/NodesMonitor/monitoring/gen/agent/v1"
	common "github.com/NodesMonitor/monitoring/gen/common/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type testStream struct {
	ctx     context.Context
	samples []*pb.Sample
	replies []*pb.Receipt
}

func (s *testStream) Context() context.Context { return s.ctx }
func (s *testStream) Recv() (*pb.Sample, error) {
	if len(s.samples) == 0 {
		return nil, io.EOF
	}
	next := s.samples[0]
	s.samples = s.samples[1:]
	return next, nil
}
func (s *testStream) Send(r *pb.Receipt) error {
	s.replies = append(s.replies, r)
	return nil
}

func TestStreamBoundaries(t *testing.T) {
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer fixture"))
	sample := func(id string, seq uint64) *pb.Sample {
		return &pb.Sample{NodeId: id, SessionId: "test", Sequence: seq, AgentVersion: "test", MeasuredUnixMs: 1, Historical: seq == 2}
	}
	fresh := sample("a", 1)
	for _, tc := range []struct {
		name                     string
		samples                  []*pb.Sample
		want                     codes.Code
		auth, stored, live, acks int
	}{
		{"history and duplicate", []*pb.Sample{fresh, sample("a", 2), fresh}, codes.OK, 3, 3, 1, 3},
		{"invalid", []*pb.Sample{sample("a", 0)}, codes.InvalidArgument, 0, 0, 0, 0},
		{"node change", []*pb.Sample{fresh, sample("b", 2)}, codes.PermissionDenied, 1, 1, 1, 1},
		{"revoked", []*pb.Sample{fresh, fresh}, codes.Unauthenticated, 2, 1, 1, 1},
		{"write failed", []*pb.Sample{fresh}, codes.Unavailable, 1, 1, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var auth, stored, live int
			stream := &testStream{ctx: ctx, samples: tc.samples}
			r := Receiver{
				Authorize: func(_ context.Context, c *common.Credential) error {
					auth++
					if c.NodeId != "a" || c.Key != "fixture" {
						t.Fatal("identity changed")
					}
					if tc.name == "revoked" && auth == 2 {
						return status.Error(codes.Unauthenticated, "revoked")
					}
					return nil
				},
				Persist: func(_ context.Context, s *pb.Sample, _ time.Time) (bool, error) {
					stored++
					if auth != stored {
						t.Fatal("write before authorization")
					}
					if tc.name == "write failed" {
						return false, io.ErrUnexpectedEOF
					}
					return stored == 3, nil
				},
				OnFresh: func(_ context.Context, _ *common.Credential, s *pb.Sample, r *pb.Receipt) {
					live++
					if s.Historical || r.Duplicate || stored != 1 {
						t.Fatal("invalid live update")
					}
				},
			}
			err := r.Receive(stream)
			if status.Code(err) != tc.want || auth != tc.auth || stored != tc.stored || live != tc.live || len(stream.replies) != tc.acks {
				t.Fatalf("err=%v auth=%d stored=%d live=%d acks=%d", err, auth, stored, live, len(stream.replies))
			}
			for i, reply := range stream.replies {
				if reply.Sequence != tc.samples[i].Sequence || reply.SessionId != "test" || reply.Duplicate != (i == 2) {
					t.Fatal("incorrect receipt")
				}
			}
		})
	}
}
