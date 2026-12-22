package main

import (
	"context"
	"encoding/json"
	"net/http"
	"time"
)

type window struct{ minutes, slots int }

var windows = map[string]window{
	"1h": {1, 60}, "6h": {2, 180}, "24h": {5, 288},
	"7d": {30, 336}, "30d": {120, 360}, "90d": {360, 360}, "365d": {1440, 365},
}
var metricGroups = map[string][]string{
	"memory": {"cpu", "ram", "swap"}, "load": {"load1", "load5", "load15"},
	"network": {"rx", "tx"}, "disk": {"disk"}, "io": {"read", "write"},
	"agent": {"agent_cpu", "agent_rss", "agent_rx", "agent_tx", "buffer_bytes", "buffer_samples"},
}

type intervalStats struct {
	Average float64 `json:"avg"`
	Low     float64 `json:"min"`
	High    float64 `json:"max"`
	Count   int64   `json:"count"`
}
type series struct {
	Metric   string           `json:"metric"`
	Resource string           `json:"resource"`
	Points   []*intervalStats `json:"points"`
}
type history struct {
	Start     time.Time `json:"start"`
	Step      int       `json:"step_seconds"`
	Slots     int       `json:"slots"`
	Series    []series  `json:"series"`
	Truncated bool      `json:"truncated,omitempty"`
}

func (m *monitor) history(ctx context.Context, id string, w window, metrics []string, now time.Time) (history, error) {
	step := time.Duration(w.minutes) * time.Minute
	start := now.UTC().Truncate(step).Add(-step * time.Duration(w.slots-1))
	h := history{Start: start, Step: w.minutes * 60, Slots: w.slots, Series: []series{}}
	// Use one database snapshot even while batches are being compacted. Select
	// the most recently active resources when names churn over a long period.
	rows, err := m.db.Query(ctx, `WITH data AS MATERIALIZED (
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
		var point intervalStats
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
			h.Series = append(h.Series, series{Metric: metric, Resource: resource, Points: make([]*intervalStats, w.slots)})
			last++
		}
		h.Series[last].Points[index] = &point
	}
	return h, rows.Err()
}

func (m *monitor) nodeHistory(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	q := r.URL.Query()
	period, ok := windows[q.Get("period")]
	metrics := metricGroups[q.Get("group")]
	if !ok || len(metrics) == 0 {
		http.Error(w, "invalid history request", 400)
		return
	}
	if !m.allowed(r.Context(), r) {
		http.Error(w, "forbidden", 403)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
	defer cancel()
	h, err := m.history(ctx, r.PathValue("id"), period, metrics, time.Now())
	if err != nil {
		http.Error(w, "history unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(h)
}
