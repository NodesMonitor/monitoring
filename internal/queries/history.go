package queries

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type IntervalStats struct {
	Average float64 `json:"avg"`
	Low     float64 `json:"min"`
	High    float64 `json:"max"`
	Count   int64   `json:"count"`
}
type Series struct {
	Metric   string           `json:"metric"`
	Resource string           `json:"resource"`
	Points   []*IntervalStats `json:"points"`
}
type History struct {
	Start     time.Time `json:"start"`
	Step      int       `json:"step_seconds"`
	Slots     int       `json:"slots"`
	Series    []Series  `json:"series"`
	Truncated bool      `json:"truncated,omitempty"`
}

func ReadHistory(ctx context.Context, db *pgxpool.Pool, id string, minutes, slots int, metrics []string, now time.Time) (History, error) {
	step := time.Duration(minutes) * time.Minute
	start := now.UTC().Truncate(step).Add(-step * time.Duration(slots-1))
	h := History{Start: start, Step: minutes * 60, Slots: slots, Series: []Series{}}
	// Use one database snapshot even while batches are being compacted. Select
	// the most recently active resources when names churn over a long period.
	rows, err := db.Query(ctx, `WITH data AS MATERIALIZED (
 SELECT metric,resource,measured_at,low,high,numerator,weight,observations
 FROM history_values
 WHERE node_id=$1 AND measured_at>=$2 AND measured_at<=$3 AND metric=ANY($4::text[])
 ), names AS (
 SELECT resource,max(measured_at) AS recent FROM data GROUP BY resource
 ORDER BY recent DESC, resource LIMIT 65
 )
 SELECT metric, resource, floor(extract(epoch FROM measured_at-$2::timestamptz)/$5::int)::int AS idx,
   sum(numerator)/sum(weight),min(low),max(high),sum(observations)::bigint
 FROM data JOIN names USING(resource) GROUP BY recent,resource,metric,idx ORDER BY recent DESC,resource,metric,idx`,
		id, start, now, metrics, h.Step)
	if err != nil {
		return h, err
	}
	defer rows.Close()
	resources := 0
	for rows.Next() {
		var metric, resource string
		var index int
		var point IntervalStats
		if err = rows.Scan(&metric, &resource, &index, &point.Average, &point.Low, &point.High, &point.Count); err != nil {
			return h, err
		}
		last := len(h.Series) - 1
		if last < 0 || h.Series[last].Resource != resource {
			resources++
			if resources > 64 {
				h.Truncated = true
				break
			}
		}
		if last < 0 || h.Series[last].Metric != metric || h.Series[last].Resource != resource {
			h.Series = append(h.Series, Series{Metric: metric, Resource: resource, Points: make([]*IntervalStats, slots)})
			last++
		}
		h.Series[last].Points[index] = &point
	}
	return h, rows.Err()
}
