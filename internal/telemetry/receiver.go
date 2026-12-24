// Package telemetry owns the agent stream protocol and sample validation.
package telemetry

import (
	"context"
	"io"
	"log"
	"strings"
	"time"

	pb "github.com/NodesMonitor/monitoring/gen/agent/v1"
	common "github.com/NodesMonitor/monitoring/gen/common/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type Stream interface {
	Context() context.Context
	Recv() (*pb.Sample, error)
	Send(*pb.Receipt) error
}

type Receiver struct {
	Authorize func(context.Context, *common.Credential) error
	// Persist returns true if the sample was already stored.
	Persist func(context.Context, *pb.Sample, time.Time) (bool, error)
	OnFresh func(context.Context, *common.Credential, *pb.Sample, *pb.Receipt)
}

func (r Receiver) Receive(stream Stream) error {
	headers := metadata.ValueFromIncomingContext(stream.Context(), "authorization")
	if len(headers) != 1 || !strings.HasPrefix(headers[0], "Bearer ") {
		return status.Error(codes.Unauthenticated, "missing key")
	}
	cred := &common.Credential{Key: strings.TrimPrefix(headers[0], "Bearer ")}
	if cred.Key == "" {
		return status.Error(codes.Unauthenticated, "missing key")
	}
	for {
		sample, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		received := time.Now().UTC()
		if !valid(sample) {
			return status.Error(codes.InvalidArgument, "invalid sample")
		}
		if cred.NodeId == "" {
			cred.NodeId = sample.NodeId
		}
		if sample.NodeId != cred.NodeId {
			return status.Error(codes.PermissionDenied, "node mismatch")
		}
		if err = r.Authorize(stream.Context(), cred); err != nil {
			return err
		}
		duplicate, err := r.Persist(stream.Context(), sample, received)
		if err != nil {
			log.Printf("store: %v", err)
			return status.Error(codes.Unavailable, "storage unavailable")
		}
		ack := &pb.Receipt{Sequence: sample.Sequence, SessionId: sample.SessionId, Duplicate: duplicate}
		if !duplicate && !sample.Historical {
			r.OnFresh(stream.Context(), cred, sample, ack)
		}
		if err = stream.Send(ack); err != nil {
			return err
		}
	}
}
