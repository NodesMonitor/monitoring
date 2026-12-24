package main

import (
	"context"
	"github.com/NodesMonitor/monitoring/internal/events"
	"github.com/NodesMonitor/monitoring/internal/storage"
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
	"github.com/NodesMonitor/monitoring/internal/control"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type monitor struct {
	pb.UnimplementedTelemetryServer
	configuration *control.Cache
	db            *pgxpool.Pool
	auth          access.AccessClient
	started       time.Time
	resume        atomic.Pointer[time.Time]
	checked       atomic.Pointer[time.Time]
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
	// Compose provides the backend address, but no DNS service configuration.
	client, err := grpc.NewClient("backend:9000", grpc.WithDisableServiceConfig(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	// Resolve the internal service before the first registration or browser request.
	client.Connect()
	defer client.Close()
	token, err := os.ReadFile("/run/secrets/control")
	if err != nil {
		log.Fatal(err)
	}
	cache, err := control.New(ctx, db, access.NewConfigurationClient(client), strings.TrimSpace(string(token)))
	if err != nil {
		log.Fatal(err)
	}
	m := &monitor{configuration: cache, db: db, auth: access.NewAccessClient(client), started: time.Now()}
	go storage.RunRetention(ctx, db)
	go m.observe(ctx)
	go cache.Run(ctx)
	go events.Run(ctx, db)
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
		if current, _ := cache.Current(time.Now()); current == nil || db.Ping(r.Context()) != nil {
			http.Error(w, "unavailable", 503)
			return
		}
		io.WriteString(w, "ok")
	})
	log.Fatal((&http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 5 * time.Second}).ListenAndServe())
}
