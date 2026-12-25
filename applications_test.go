package main

import (
	"context"
	access "github.com/NodesMonitor/monitoring/gen/backend/v1"
	common "github.com/NodesMonitor/monitoring/gen/common/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"testing"
)

type appAccess struct {
	access.AccessClient
	seen *access.ApplicationRequest
}

func (a *appAccess) ExchangeApplication(_ context.Context, r *access.ApplicationRequest, _ ...grpc.CallOption) (*common.ApplicationJob, error) {
	a.seen = r
	return nil, status.Error(codes.Unavailable, "offline")
}
func TestAppRequiresLiveBackend(t *testing.T) {
	a := &appAccess{}
	m := monitor{auth: a}
	r := &common.ApplicationReport{NodeId: "abcb8aea-0582-4c44-8d01-b9ff89b91bfe"}
	ctx := context.Background()
	if _, err := m.ExchangeApplication(ctx, r); status.Code(err) != codes.Unauthenticated || a.seen != nil {
		t.Fatal(err)
	}
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", "Bearer test"))
	if _, err := m.ExchangeApplication(ctx, r); status.Code(err) != codes.Unavailable || a.seen.Credential.Key != "test" || a.seen.Credential.NodeId != r.NodeId {
		t.Fatal(err)
	}
}
