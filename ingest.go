package main

import (
	"context"
	"crypto/sha256"
	"github.com/NodesMonitor/monitoring/internal/storage"
	"log"
	"os"
	"time"

	pb "github.com/NodesMonitor/monitoring/gen/agent/v1"
	access "github.com/NodesMonitor/monitoring/gen/backend/v1"
	common "github.com/NodesMonitor/monitoring/gen/common/v1"
	"github.com/NodesMonitor/monitoring/internal/probes"
	"github.com/NodesMonitor/monitoring/internal/telemetry"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func (m *monitor) Register(ctx context.Context, req *common.Enrollment) (*common.Credential, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return m.auth.Register(ctx, req)
}

func (m *monitor) checkAgent(parent context.Context, cred *common.Credential) error {
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	_, err := m.auth.CheckAgent(ctx, cred)
	cancel()
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded:
		// Read the current enrollment through the narrowly scoped Backend
		// function. Never turn a denial into an authorization cache hit.
		ctx, cancel = context.WithTimeout(parent, 2*time.Second)
		defer cancel()
		sum := sha256.Sum256([]byte(cred.Key))
		var ok bool
		if queryErr := m.db.QueryRow(ctx, "SELECT backend.agent_authorized($1::uuid,$2)", cred.NodeId, sum[:]).Scan(&ok); queryErr != nil {
			return status.Error(codes.Unavailable, "credential check unavailable")
		}
		if !ok {
			return status.Error(codes.Unauthenticated, "invalid credential")
		}
		return nil
	default:
		return err
	}
}

func (m *monitor) Connect(stream pb.Telemetry_ConnectServer) error {
	receiver := telemetry.Receiver{
		Authorize: m.checkAgent,
		Persist: func(ctx context.Context, s *pb.Sample, received time.Time) (bool, error) {
			return storage.Save(ctx, m.db, s, received)
		},
		OnFresh: m.onFresh,
	}
	return receiver.Receive(stream)
}

func (m *monitor) onFresh(parent context.Context, cred *common.Credential, sample *pb.Sample, ack *pb.Receipt) {
	if os.Getenv("TCP_PEER_FROM_NGINX") == "1" {
		m.observePeer(parent, cred)
	}
	if sample.UpdateArch == "" {
		return
	}
	// A temporary control-plane failure must not discard a durable telemetry receipt.
	ctx, cancel := context.WithTimeout(parent, 2*time.Second)
	defer cancel()
	job, jobErr := m.auth.ExchangeUpdate(ctx, &access.UpdateRequest{
		Credential: cred, AgentVersion: sample.AgentVersion, HelperVersion: sample.HelperVersion,
		Arch: sample.UpdateArch, Result: sample.UpdateResult,
	})
	if jobErr == nil && job.GetNodeId() == cred.NodeId && job.GetId() != "" {
		ack.UpdateJob = job
	}
}

func (m *monitor) observePeer(parent context.Context, cred *common.Credential) {
	// Nginx overwrites this field. Never trust a node's inventory IP or X-Forwarded-For.
	var address any
	if values := metadata.ValueFromIncomingContext(parent, "x-nm-peer"); len(values) == 1 && probes.PublicPeer(values[0]) {
		address = values[0]
	}
	sum := sha256.Sum256([]byte(cred.Key))
	ctx, cancel := context.WithTimeout(parent, time.Second)
	_, peerErr := m.db.Exec(ctx, "SELECT backend.observe_peer($1::uuid,$2,$3::text::inet)", cred.NodeId, sum[:], address)
	cancel()
	if peerErr != nil {
		log.Print("cannot record agent peer")
	}
}
