package main

import (
	"context"
	access "github.com/NodesMonitor/monitoring/gen/backend/v1"
	common "github.com/NodesMonitor/monitoring/gen/common/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"testing"
)

type authResult struct {
	access.AccessClient
	code codes.Code
}

func (a authResult) CheckAgent(context.Context, *common.Credential, ...grpc.CallOption) (*emptypb.Empty, error) {
	return nil, status.Error(a.code, "backend")
}
func TestAgentDecisionsAreFinal(t *testing.T) {
	for _, code := range []codes.Code{codes.OK, codes.Unauthenticated, codes.PermissionDenied, codes.InvalidArgument, codes.Internal} {
		m := monitor{auth: authResult{code: code}}
		if got := status.Code(m.checkAgent(context.Background(), &common.Credential{})); got != code {
			t.Fatal(got)
		}
	}
}
func TestUnavailableBackendRejectsUnknownAgents(t *testing.T) {
	m, id := testDatabase(t)
	ctx := context.Background()
	var installed bool
	if err := m.db.QueryRow(ctx, "SELECT EXISTS(SELECT FROM pg_proc WHERE proname='agent_authorized')").Scan(&installed); err != nil {
		t.Fatal(err)
	}
	want := codes.Unavailable
	if installed {
		want = codes.Unauthenticated
	}
	for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded} {
		m.auth = authResult{code: code}
		if got := status.Code(m.checkAgent(ctx, &common.Credential{NodeId: id, Key: "unknown"})); got != want {
			t.Fatal(got)
		}
	}
}
