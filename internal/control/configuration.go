// Package control maintains the last complete configuration accepted from Backend.
package control

import (
	"bytes"
	"context"
	"errors"
	"log"
	"sync/atomic"
	"time"

	pb "github.com/NodesMonitor/monitoring/gen/backend/v1"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type state struct {
	reply     *pb.ConfigurationReply
	confirmed time.Time
}

type Cache struct {
	current atomic.Pointer[state]
	db      *pgxpool.Pool
	client  pb.ConfigurationClient
	token   string
}

func New(ctx context.Context, db *pgxpool.Pool, client pb.ConfigurationClient, token string) (*Cache, error) {
	if len(token) < 32 {
		return nil, errors.New("invalid control credential")
	}
	c := &Cache{db: db, client: client, token: token}
	cached, err := load(ctx, db)
	if err != nil {
		return nil, err
	}
	if cached != nil {
		c.current.Store(&state{reply: cached})
	}
	return c, nil
}

// Cached enrollment and rules survive outages. Never initiate new external
// connections from a disk snapshot without a recent authorization refresh.
func (c *Cache) Current(now time.Time) (*pb.Snapshot, bool) {
	old := c.current.Load()
	if old == nil {
		return nil, false
	}
	return old.reply.Snapshot, !old.confirmed.IsZero() && now.Sub(old.confirmed) < 12*time.Second
}

func validID(s string) bool {
	var id pgtype.UUID
	return id.Scan(s) == nil && id.String() == s
}

func validate(snapshot *pb.Snapshot) error {
	nodes := make(map[string]bool, len(snapshot.Nodes))
	for _, n := range snapshot.Nodes {
		if n == nil || !validID(n.NodeId) || nodes[n.NodeId] || len(n.TcpEndpoints) > 5 ||
			n.Failures < 1 || n.Failures > 5 || n.TimeoutSeconds < 1 || n.TimeoutSeconds > 3 {
			return errors.New("invalid observation target")
		}
		switch n.IntervalSeconds {
		case 30, 60, 120, 300:
		default:
			return errors.New("invalid probe interval")
		}
		nodes[n.NodeId] = true
	}
	for _, r := range snapshot.Rules {
		if r == nil || !nodes[r.NodeId] || !validID(r.Revision) || r.ThresholdPercent < 1 || r.ThresholdPercent > 99 || r.HoldMinutes > 1440 {
			return errors.New("invalid threshold rule")
		}
		switch r.Source {
		case "cpu", "ram", "disk":
		default:
			return errors.New("invalid threshold source")
		}
	}
	return nil
}

// Refresh has one writer. Readers only observe immutable committed snapshots.
func (c *Cache) Refresh(ctx context.Context, now time.Time) error {
	req := new(pb.ConfigurationRequest)
	old := c.current.Load()
	if old != nil {
		req.Revision = old.reply.Revision
	}
	ctx = metadata.AppendToOutgoingContext(ctx, "nm-control-bin", c.token)
	reply, err := c.client.Read(ctx, req, grpc.WaitForReady(true), grpc.MaxCallRecvMsgSize(32<<20))
	if err != nil {
		return err
	}
	if len(reply.GetRevision()) != 32 {
		return errors.New("missing configuration revision")
	}
	if reply.Snapshot == nil {
		if old == nil || !bytes.Equal(req.Revision, reply.Revision) {
			return errors.New("missing configuration snapshot")
		}
		reply = old.reply
	} else {
		if err = validate(reply.Snapshot); err != nil {
			return err
		}
		if err = store(ctx, c.db, reply); err != nil {
			return err
		}
	}
	c.current.Store(&state{reply: reply, confirmed: now})
	return nil
}

func (c *Cache) Run(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	failed := false
	for {
		check, cancel := context.WithTimeout(ctx, 4*time.Second)
		err := c.Refresh(check, time.Now())
		cancel()
		if err != nil && !failed {
			log.Print("configuration refresh failed, retaining last snapshot")
		}
		if err == nil && failed {
			log.Print("configuration refresh restored")
		}
		failed = err != nil
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
