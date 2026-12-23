package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	pb "github.com/NodesMonitor/monitoring/gen/agent/v1"
	access "github.com/NodesMonitor/monitoring/gen/backend/v1"
	common "github.com/NodesMonitor/monitoring/gen/common/v1"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type monitor struct {
	pb.UnimplementedTelemetryServer
	db      *pgxpool.Pool
	auth    access.AccessClient
	started time.Time
	resume  atomic.Pointer[time.Time]
	checked atomic.Pointer[time.Time]
}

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
		if err = m.checkAgent(stream.Context(), cred); err != nil {
			return err
		}
		duplicate, err := save(stream.Context(), m.db, sample, received)
		if err != nil {
			log.Printf("store: %v", err)
			return status.Error(codes.Unavailable, "storage unavailable")
		}
		ack := &pb.Receipt{Sequence: sample.Sequence, SessionId: sample.SessionId, Duplicate: duplicate}
		if !duplicate && !sample.Historical && os.Getenv("TCP_PEER_FROM_NGINX") == "1" {
			// Nginx overwrites this field. Never trust a node's inventory IP or X-Forwarded-For.
			var address any
			if values := metadata.ValueFromIncomingContext(stream.Context(), "x-nm-peer"); len(values) == 1 && publicPeer(values[0]) {
				address = values[0]
			}
			sum := sha256.Sum256([]byte(cred.Key))
			ctx, cancel := context.WithTimeout(stream.Context(), time.Second)
			_, peerErr := m.db.Exec(ctx, "SELECT backend.observe_peer($1::uuid,$2,$3::text::inet)", cred.NodeId, sum[:], address)
			cancel()
			if peerErr != nil {
				log.Print("cannot record agent peer")
			}
		}
		if !duplicate && !sample.Historical && sample.UpdateArch != "" {
			// A temporary control-plane failure must not discard a durable telemetry receipt.
			ctx, cancel := context.WithTimeout(stream.Context(), 2*time.Second)
			job, jobErr := m.auth.ExchangeUpdate(ctx, &access.UpdateRequest{
				Credential: cred, AgentVersion: sample.AgentVersion, HelperVersion: sample.HelperVersion,
				Arch: sample.UpdateArch, Result: sample.UpdateResult,
			})
			cancel()
			if jobErr == nil && job.GetNodeId() == cred.NodeId && job.GetId() != "" {
				ack.UpdateJob = job
			}
		}
		if err = stream.Send(ack); err != nil {
			return err
		}
	}
}

func (m *monitor) allowed(ctx context.Context, r *http.Request) bool {
	cookie, err := r.Cookie("__Host-nm")
	if err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	_, err = m.auth.CheckUser(ctx, &access.UserRequest{Session: cookie.Value, NodeId: r.PathValue("id")})
	return err == nil
}

func (m *monitor) metrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !m.allowed(r.Context(), r) {
		http.Error(w, "forbidden", 403)
		return
	}
	s, err := m.latest(r.Context(), r.PathValue("id"))
	if err != nil {
		http.Error(w, "unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s)
}

func (m *monitor) watch(w http.ResponseWriter, r *http.Request) {
	if !m.allowed(r.Context(), r) {
		http.Error(w, "forbidden", 403)
		return
	}
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer conn.CloseNow()
	ctx := conn.CloseRead(r.Context())
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		s, err := m.latest(ctx, r.PathValue("id"))
		if err != nil {
			return
		}
		write, cancel := context.WithTimeout(ctx, 3*time.Second)
		err = wsjson.Write(write, conn, s)
		cancel()
		if err != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		if !m.allowed(ctx, r) {
			return
		}
	}
}

func main() {
	ctx := context.Background()
	secret, err := os.ReadFile("/run/secrets/monitoring")
	if err != nil {
		log.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig("host=db user=monitoring dbname=nodemonitor connect_timeout=3")
	if err != nil {
		log.Fatal(err)
	}
	cfg.ConnConfig.Password = strings.TrimSpace(string(secret))
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	if err = migrate(ctx, db); err != nil {
		log.Fatal(err)
	}
	client, err := grpc.NewClient("backend:9000", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	// Resolve the internal service before the first registration or browser request.
	client.Connect()
	defer client.Close()
	m := &monitor{db: db, auth: access.NewAccessClient(client), started: time.Now()}
	go m.retention(ctx)
	go m.observe(ctx)
	go m.watchRules(ctx)
	go m.relay(ctx)
	listener, err := net.Listen("tcp", ":9090")
	if err != nil {
		log.Fatal(err)
	}
	server := grpc.NewServer(grpc.MaxRecvMsgSize(128 << 10))
	pb.RegisterTelemetryServer(server, m)
	go func() { log.Fatal(server.Serve(listener)) }()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ws/fleet", m.watchFleet)
	mux.HandleFunc("GET /metrics/trend", m.fleetTrend)
	mux.HandleFunc("GET /metrics/sparks", m.fleetSparks)
	mux.HandleFunc("GET /metrics/availability", m.availability)
	mux.HandleFunc("GET /metrics/{id}/availability", m.availability)
	mux.HandleFunc("GET /metrics/{id}", m.metrics)
	mux.HandleFunc("GET /metrics/{id}/history", m.nodeHistory)
	mux.HandleFunc("GET /ws/{id}", m.watch)
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, r *http.Request) {
		if db.Ping(r.Context()) != nil {
			http.Error(w, "unavailable", 503)
			return
		}
		io.WriteString(w, "ok")
	})
	log.Fatal((&http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 5 * time.Second}).ListenAndServe())
}
