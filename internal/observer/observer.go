package observer

import (
	"context"
	"time"

	pb "github.com/NodesMonitor/monitoring/gen/backend/v1"
	"github.com/NodesMonitor/monitoring/internal/probes"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const GapLimit = 12 * time.Second

func Poll(ctx context.Context, p *probes.Scheduler, nodes []Target, now time.Time) {
	targets := make([]probes.Target, len(nodes))
	for i, n := range nodes {
		targets[i] = n.Target
	}
	p.Poll(ctx, targets, now)
}

type Observer struct {
	DB        *pgxpool.Pool
	Probes    *probes.Scheduler
	TrustPeer bool
}

// Inspect performs external checks before acquiring the observer clock lock.
func (o Observer) Inspect(ctx context.Context, snapshot *pb.Snapshot, fresh bool, start, now time.Time, first bool) (time.Time, error) {
	nodes, err := targets(ctx, o.DB, snapshot, o.TrustPeer)
	if err != nil {
		return start, err
	}
	if fresh {
		Poll(ctx, o.Probes, nodes, now)
	} else {
		// Drop stale port results, but keep the observation and its incident open.
		o.Probes.Poll(ctx, nil, now)
	}
	err = pgx.BeginFunc(ctx, o.DB, func(tx pgx.Tx) error {
		var last time.Time
		err := tx.QueryRow(ctx, `SELECT checked_at FROM observer_clock FOR UPDATE`).Scan(&last)
		if err != nil && err != pgx.ErrNoRows {
			return err
		}
		if !last.IsZero() && !now.After(last) {
			return nil
		}

		states, err := load(ctx, tx)
		if err != nil {
			return err
		}
		batch := Batch{States: states}
		if !last.IsZero() && (first || now.Sub(last) > GapLimit) {
			if !first {
				start = now
			}
			batch.Gap(last, now)
		}
		batch.Update(nodes, o.Probes, start, now)
		if err := batch.Save(ctx, tx); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO observer_clock(checked_at) VALUES($1) ON CONFLICT(singleton) DO UPDATE SET checked_at=excluded.checked_at`, now)
		return err
	})
	return start, err
}
