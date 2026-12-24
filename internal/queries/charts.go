package queries

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type TrendPoint struct {
	Time time.Time `json:"time"`
	CPU  *float64  `json:"cpu"`
	RAM  *float64  `json:"ram"`
}

// Average within each node first so frequent senders do not dominate the chart.
func Trend(ctx context.Context, db *pgxpool.Pool, ids []string, step int) ([]TrendPoint, error) {
	rows, err := db.Query(ctx, `
 WITH bounds AS (
  SELECT make_interval(mins => $2::int) step,
    date_bin(make_interval(mins => $2::int),now(),'2000-01-01'::timestamptz) last
 ), per_node AS (
  SELECT node_id, date_bin(step,measured_at,last) bucket, avg(cpu_percent) cpu,
         avg(100.0*ram_used_bytes/nullif(ram_total_bytes,0)) ram
  FROM samples CROSS JOIN bounds
  WHERE node_id=ANY($1::uuid[]) AND measured_at>=last-59*step AND measured_at<=now()
  GROUP BY node_id,bucket
 )
 SELECT t,avg(cpu)::float8,avg(ram)::float8
 FROM bounds CROSS JOIN LATERAL generate_series(last-59*step,last,step) t
 LEFT JOIN per_node ON bucket=t GROUP BY t ORDER BY t`, ids, step)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	points := make([]TrendPoint, 0, 60)
	for rows.Next() {
		var p TrendPoint
		if err = rows.Scan(&p.Time, &p.CPU, &p.RAM); err != nil {
			return nil, err
		}
		points = append(points, p)
	}
	return points, rows.Err()
}

// 30 two-minute buckets for every authorized node in one round-trip.
type Spark struct {
	CPU [30]*float64 `json:"cpu"`
	RAM [30]*float64 `json:"ram"`
}

func Sparks(ctx context.Context, db *pgxpool.Pool, ids []string, now time.Time) (map[string]*Spark, error) {
	result := make(map[string]*Spark)
	if len(ids) == 0 {
		return result, nil
	}
	start := now.UTC().Truncate(2 * time.Minute).Add(-58 * time.Minute)
	rows, err := db.Query(ctx, `SELECT node_id::text,floor(extract(epoch FROM measured_at-$2::timestamptz)/120)::int AS idx,
   avg(cpu_percent),avg(100::float8*ram_used_bytes/nullif(ram_total_bytes,0))
   FROM samples WHERE node_id=ANY($1::uuid[]) AND measured_at>=$2 AND measured_at<=$3
   GROUP BY node_id,idx`, ids, start, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var i int
		var cpu, ram *float64
		if err := rows.Scan(&id, &i, &cpu, &ram); err != nil {
			return nil, err
		}
		if result[id] == nil {
			result[id] = &Spark{}
		}
		result[id].CPU[i], result[id].RAM[i] = cpu, ram
	}
	return result, rows.Err()
}
