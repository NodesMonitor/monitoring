package main

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

type interval struct {
	Status string    `json:"status"`
	Start  time.Time `json:"start"`
	End    time.Time `json:"end"`
}
type stats struct {
	Status    string     `json:"status"`
	Known     float64    `json:"known_seconds"`
	Down      float64    `json:"downtime_seconds"`
	Coverage  float64    `json:"coverage"`
	Percent   *float64   `json:"availability"`
	Failures  int        `json:"failures"`
	Last      *time.Time `json:"last_failure"`
	Mean      *float64   `json:"mean_recovery_seconds"`
	Longest   *float64   `json:"max_recovery_seconds"`
	Streak    float64    `json:"continuous_seconds"`
	Intervals []interval `json:"intervals"`
}

func (s *stats) ratio(window float64) {
	if window > 0 {
		s.Coverage = 100 * s.Known / window
	}
	if s.Known > 0 {
		v := 100 * (s.Known - s.Down) / s.Known
		s.Percent = &v
	}
}

type change struct {
	Node, Source, Target, Status string
	Since                        time.Time
	Incident                     string
}

// Walk backwards by detection order. A confirmed missed heartbeat moves the
// beginning of downtime back to the expected packet, replacing provisional delay.
func summarize(rows []change, from, to time.Time) stats {
	s := stats{Status: "unknown", Intervals: []interval{}}
	end := to
	continuous := true
	seen := map[string]bool{}
	recovered := map[string]float64{}
	recovery := false
	for _, row := range rows {
		if !end.After(from) {
			break
		}
		start := row.Since
		if start.Before(from) {
			start = from
		}
		if !start.Before(end) {
			continue
		}
		span := end.Sub(start).Seconds()
		if len(s.Intervals) == 0 {
			s.Status = row.Status
		}
		s.Intervals = append(s.Intervals, interval{row.Status, start, end})
		switch row.Status {
		case "online", "unstable":
			s.Known += span
			if continuous {
				s.Streak += span
			}
			recovery = true
		case "offline":
			continuous = false
			s.Known += span
			s.Down += span
			if !seen[row.Incident] {
				s.Failures++
				if s.Last == nil {
					s.Last = &start
				}
				seen[row.Incident] = true
			}
			if recovery {
				recovered[row.Incident] += span
			}
		case "disabled":
			continuous = false
			recovery = false
		default:
			continuous = false
		}
		end = start
	}
	if len(recovered) > 0 {
		var sum, longest float64
		for _, v := range recovered {
			sum += v
			longest = max(longest, v)
		}
		mean := sum / float64(len(recovered))
		s.Mean = &mean
		s.Longest = &longest
	}
	s.ratio(to.Sub(from).Seconds())
	return s
}

// A node is down if any configured port is down. Count overlapping outages once.
// TCP rows arrive newest first. Process all changes of the same sweep together.
func mergeTCP(rows []change) []change {
	states := map[string]string{}
	var incident string
	var merged []change
	for i := len(rows) - 1; i >= 0; {
		at := rows[i].Since
		for i >= 0 && rows[i].Since.Equal(at) {
			row := rows[i]
			if row.Status == "disabled" {
				delete(states, row.Target)
			} else {
				states[row.Target] = row.Status
			}
			i--
		}
		status := "disabled"
		if len(states) > 0 {
			status = "online"
		}
		for _, v := range states {
			if v == "offline" {
				status = v
				break
			}
			if v == "unknown" || (v == "unstable" && status == "online") {
				status = v
			}
		}
		if len(merged) > 0 && merged[len(merged)-1].Status == status {
			continue
		}
		if status == "offline" && incident == "" {
			incident = at.String()
		} else if status == "disabled" || status == "online" || status == "unstable" {
			incident = ""
		}
		merged = append(merged, change{Status: status, Since: at, Incident: incident})
	}
	slices.Reverse(merged)
	return merged
}

type report struct {
	Targets map[string]map[string]stats `json:"targets"`
	Start   time.Time                   `json:"start"`
	End     time.Time                   `json:"end"`
	Nodes   map[string]map[string]stats `json:"nodes"`
	Fleet   map[string]*stats           `json:"fleet"`
}

func (m *monitor) report(ctx context.Context, ids []string, window time.Duration, now time.Time) (report, error) {
	from := now.Add(-window)
	result := report{Targets: map[string]map[string]stats{}, Start: from, End: now, Nodes: map[string]map[string]stats{}, Fleet: map[string]*stats{"heartbeat": {}, "tcp": {}}}
	rows, err := m.db.Query(ctx, `WITH selected AS (
 (SELECT DISTINCT ON (node_id,source,target) * FROM observations
 WHERE node_id=ANY($1::uuid[]) AND detected_at<$2 ORDER BY node_id,source,target,detected_at DESC,id DESC)
 UNION ALL SELECT * FROM observations WHERE node_id=ANY($1::uuid[]) AND detected_at BETWEEN $2 AND $3
 )
 SELECT node_id::text,source,target,status,since,coalesce(incident_id::text,'')
 FROM selected ORDER BY detected_at DESC,id DESC`, ids, from, now)
	if err != nil {
		return result, err
	}
	changes, err := pgx.CollectRows(rows, pgx.RowToStructByPos[change])
	if err != nil {
		return result, err
	}
	by := make(map[key][]change)
	ports := map[string]map[string][]change{}
	for _, c := range changes {
		k := key{c.Node, c.Source, ""}
		by[k] = append(by[k], c)
		if c.Source == "tcp" {
			if ports[c.Node] == nil {
				ports[c.Node] = map[string][]change{}
			}
			ports[c.Node][c.Target] = append(ports[c.Node][c.Target], c)
		}
	}
	withGap := func(rows []change) []change {
		if last := m.gap(now); last != nil && len(rows) > 0 && rows[0].Status != "disabled" {
			return append([]change{{Status: "unknown", Since: *last}}, rows...)
		}
		return rows
	}
	for _, id := range ids {
		result.Nodes[id] = map[string]stats{}
		result.Targets[id] = map[string]stats{}
		for addr, series := range ports[id] {
			if series[0].Status != "disabled" || series[0].Since.After(from) {
				result.Targets[id][addr] = summarize(withGap(series), from, now)
			}
		}
		for src, total := range result.Fleet {
			series := by[key{id, src, ""}]
			if src == "tcp" {
				series = mergeTCP(series)
			}
			s := summarize(withGap(series), from, now)
			result.Nodes[id][src] = s
			total.Known += s.Known
			total.Down += s.Down
			total.Failures += s.Failures
		}
	}
	for _, total := range result.Fleet {
		total.ratio(window.Seconds() * float64(len(ids)))
	}
	return result, nil
}

func (m *monitor) availability(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	days := map[string]int{"24h": 1, "7d": 7, "30d": 30, "90d": 90}[r.URL.Query().Get("period")]
	if days == 0 {
		http.Error(w, "invalid period", 400)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	var ids []string
	if id := r.PathValue("id"); id != "" {
		if !m.allowed(ctx, r) {
			http.Error(w, "forbidden", 403)
			return
		}
		ids = []string{id}
	} else {
		var err error
		ids, err = m.fleetIDs(ctx, r)
		if err != nil {
			http.Error(w, "forbidden", 403)
			return
		}
	}
	result, err := m.report(ctx, ids, time.Duration(days)*24*time.Hour, time.Now().UTC())
	if err != nil {
		http.Error(w, "unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
}
