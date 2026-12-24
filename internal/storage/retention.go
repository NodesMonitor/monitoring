package storage

import (
	"context"
	"errors"
	"github.com/jackc/pgx/v5/pgxpool"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
)

type tier struct {
	from, to int
	age      time.Duration
}

const day = 24 * time.Hour

var tiers = []tier{
	{0, 5, day},
	{5, 15, 7 * day},
	{15, 60, 30 * day},
}

// Source rows and their replacements never become visible together. A delayed
// packet can join an existing bucket without replaying the old observations.
const mergeBuckets = `
WITH grouped AS MATERIALIZED (
 SELECT node_id, date_bin(make_interval(mins=>$3::int),measured_at,'2000-01-01'::timestamptz) AS bucket,
        metric,resource,min(low) AS low,max(high) AS high,
        sum(numerator) AS numerator,sum(weight) AS weight,sum(observations)::bigint AS n
 FROM history_values WHERE minutes=$1 AND measured_at<=$2
 GROUP BY node_id,bucket,metric,resource
), written AS (
 INSERT INTO metric_rollups(node_id,minutes,measured_at,metric,resource,low,high,numerator,weight,observations)
 SELECT node_id,$3,bucket,metric,resource,low,high,numerator,weight,n FROM grouped
 ON CONFLICT(node_id,minutes,measured_at,metric,resource) DO UPDATE SET
   low=least(metric_rollups.low,excluded.low),high=greatest(metric_rollups.high,excluded.high),
   numerator=metric_rollups.numerator+excluded.numerator,weight=metric_rollups.weight+excluded.weight,
   observations=metric_rollups.observations+excluded.observations
 RETURNING node_id,measured_at,metric,resource,observations
)
SELECT count(*),count(w.observations) FILTER (WHERE w.observations=g.n+coalesce(old.observations,0)),
       coalesce(sum(g.n) FILTER (WHERE $1::smallint<>0 OR g.metric='packet'),0)::bigint
FROM grouped g
LEFT JOIN written w ON (w.node_id,w.measured_at,w.metric,w.resource)=(g.node_id,g.bucket,g.metric,g.resource)
LEFT JOIN metric_rollups old ON old.minutes=$3 AND (old.node_id,old.measured_at,old.metric,old.resource)=(g.node_id,g.bucket,g.metric,g.resource)`

func compact(ctx context.Context, tx pgx.Tx, t tier, now time.Time) (bool, error) {
	// Limit work per transaction, including all ties at the last timestamp.
	source := "SELECT measured_at FROM samples WHERE measured_at<$1"
	args := []any{now.UTC().Add(-t.age).Truncate(time.Duration(t.to) * time.Minute)}
	if t.from != 0 {
		source = "SELECT measured_at FROM metric_rollups WHERE measured_at<$1 AND minutes=$2"
		args = append(args, t.from)
	}
	var last *time.Time
	var count int
	if err := tx.QueryRow(ctx, "SELECT max(measured_at),count(*) FROM ("+source+" ORDER BY measured_at LIMIT 3000) batch", args...).Scan(&last, &count); err != nil || last == nil {
		return false, err
	}
	var expected, written, observations int64
	if err := tx.QueryRow(ctx, mergeBuckets, t.from, *last, t.to).Scan(&expected, &written, &observations); err != nil {
		return false, err
	}
	if expected == 0 || written != expected || observations < int64(count) {
		return false, errors.New("incomplete rollup")
	}
	var removed int64
	if t.from == 0 {
		tag, err := tx.Exec(ctx, "DELETE FROM samples WHERE measured_at<=$1", *last)
		if err != nil {
			return false, err
		}
		removed = tag.RowsAffected()
	} else {
		err := tx.QueryRow(ctx, `WITH moved AS (DELETE FROM metric_rollups WHERE minutes=$1 AND measured_at<=$2 RETURNING observations)
    SELECT coalesce(sum(observations),0)::bigint FROM moved`, t.from, *last).Scan(&removed)
		if err != nil {
			return false, err
		}
	}
	if removed != observations {
		return false, errors.New("rollup source count mismatch")
	}
	return count == 3000, nil
}

func Maintain(ctx context.Context, db *pgxpool.Pool, now time.Time) (bool, error) {
	more := false
	err := pgx.BeginTxFunc(ctx, db, pgx.TxOptions{IsoLevel: pgx.RepeatableRead}, func(tx pgx.Tx) error {
		var locked bool
		if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock(4103)").Scan(&locked); err != nil || !locked {
			return err
		}
		var err error
		more, err = Compact(ctx, tx, now)
		return err
	})
	return more, err
}

func RunRetention(ctx context.Context, db *pgxpool.Pool) {
	for {
		batch, cancel := context.WithTimeout(ctx, 45*time.Second)
		pending, err := Maintain(batch, db, time.Now())
		cancel()
		delay := 5 * time.Minute
		if err != nil {
			log.Printf("history maintenance: %v", err)
		} else if pending {
			delay = time.Second
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

// Compact advances each rollup tier in the caller's locked transaction.
func Compact(ctx context.Context, tx pgx.Tx, now time.Time) (bool, error) {
	more := false
	for _, t := range tiers {
		pending, err := compact(ctx, tx, t, now)
		if err != nil {
			return false, err
		}
		more = more || pending
	}
	cutoff := now.UTC().Add(-365 * day).Truncate(time.Hour)
	if _, err := tx.Exec(ctx, "DELETE FROM metric_rollups WHERE minutes=60 AND measured_at<$1", cutoff); err != nil {
		return false, err
	}
	_, err := tx.Exec(ctx, "DELETE FROM receipts WHERE accepted_at<$1", cutoff)
	return more, err
}
