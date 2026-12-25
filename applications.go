package main

import (
	"context"
	"strings"
	"time"

	access "github.com/NodesMonitor/monitoring/gen/backend/v1"
	common "github.com/NodesMonitor/monitoring/gen/common/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Application exchanges require live authorization in Backend. Never queue a
// signed installation in the telemetry spool or use the offline metrics cache.
func (m *monitor) ExchangeApplication(ctx context.Context, report *common.ApplicationReport) (*common.ApplicationJob, error) {
	headers := metadata.ValueFromIncomingContext(ctx, "authorization")
	if len(headers) != 1 || !strings.HasPrefix(headers[0], "Bearer ") || len(headers[0]) <= 7 {
		return nil, status.Error(codes.Unauthenticated, "missing key")
	}
	if len(report.GetNodeId()) != 36 || proto.Size(report) > 4096 {
		return nil, status.Error(codes.InvalidArgument, "invalid application report")
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	return m.auth.ExchangeApplication(ctx, &access.ApplicationRequest{
		Credential: &common.Credential{NodeId: report.NodeId, Key: headers[0][7:]}, Report: report,
	})
}
