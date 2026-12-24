package events

import (
	"context"
	"github.com/jackc/pgx/v5/pgxpool"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
)

type event struct {
	ID, Incident, Node, Source, Target, Action string
	Effective, Detected                        time.Time
	Reading                                    *float64
	Threshold, HoldMinutes                     *int
}

// A Redis write alone is not delivery. Keep each event in PostgreSQL until
// Backend commits its receipt. Only the head of each source can be in flight.
func publish(ctx context.Context, db *pgxpool.Pool, r *redis.Client) error {
	_, err := db.Exec(ctx, `DELETE FROM event_outbox WHERE backend.event_processed(event_id)`)
	if err != nil {
		return err
	}
	rows, err := db.Query(ctx, `SELECT event_id::text,incident_id::text,node_id::text,source,target,action,effective,detected,reading,threshold,hold_minutes
 FROM event_outbox e WHERE retry_at<=now() AND NOT EXISTS (
 SELECT 1 FROM event_outbox earlier WHERE earlier.node_id=e.node_id AND earlier.source=e.source AND earlier.seq<e.seq)
 ORDER BY seq LIMIT 128`)
	if err != nil {
		return err
	}
	events, err := pgx.CollectRows(rows, pgx.RowToStructByPos[event])
	if err != nil || len(events) == 0 {
		return err
	}
	ids := make([]string, 0, len(events))
	pipe := r.Pipeline()
	for _, e := range events {
		ids = append(ids, e.ID)
		fields := map[string]any{
			"event_id": e.ID, "incident_id": e.Incident, "node_id": e.Node, "target": e.Target, "source": e.Source,
			"action": e.Action, "effective": e.Effective.UTC().Format(time.RFC3339Nano), "detected": e.Detected.UTC().Format(time.RFC3339Nano),
		}
		if e.Reading != nil && e.Threshold != nil && e.HoldMinutes != nil {
			fields["reading"], fields["threshold"], fields["hold_minutes"] = *e.Reading, *e.Threshold, *e.HoldMinutes
		}
		pipe.XAdd(ctx, &redis.XAddArgs{Stream: "nm:availability", MaxLen: 10000, Approx: true, Values: fields})
	}
	if _, err = pipe.Exec(ctx); err != nil {
		return err
	}
	_, err = db.Exec(ctx, `UPDATE event_outbox SET retry_at=now()+interval '15 seconds' WHERE event_id=ANY($1::uuid[])`, ids)
	return err
}
func Run(ctx context.Context, db *pgxpool.Pool) {
	r := redis.NewClient(&redis.Options{Addr: "redis:6379", DialTimeout: 2 * time.Second, MaxRetries: -1, ContextTimeoutEnabled: true})
	defer r.Close()
	wait := time.Second
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		send, cancel := context.WithTimeout(ctx, 4*time.Second)
		err := publish(send, db, r)
		cancel()
		if err != nil {
			if wait == time.Second {
				log.Print("event delivery interrupted, retrying")
			}
			wait = min(wait*2, 15*time.Second)
		} else {
			wait = time.Second
		}
	}
}
