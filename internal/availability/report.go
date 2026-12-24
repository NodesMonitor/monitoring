// Package availability calculates per-node, per-port and weighted fleet statistics.
package availability

import (
	"slices"
	"time"
)

type seriesKey struct{ Node, Source string }

type Interval struct {
	Status string    `json:"status"`
	Start  time.Time `json:"start"`
	End    time.Time `json:"end"`
}
type Stats struct {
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
	Intervals []Interval `json:"intervals"`
}

func (s *Stats) ratio(window float64) {
	if window > 0 {
		s.Coverage = 100 * s.Known / window
	}
	if s.Known > 0 {
		v := 100 * (s.Known - s.Down) / s.Known
		s.Percent = &v
	}
}

type Change struct {
	Node, Source, Target, Status string
	Since                        time.Time
	Incident                     string
}

// Walk backwards by detection order. A confirmed missed heartbeat moves the
// beginning of downtime back to the expected packet, replacing provisional delay.
func summarize(rows []Change, from, to time.Time) Stats {
	s := Stats{Status: "unknown", Intervals: []Interval{}}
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
		s.Intervals = append(s.Intervals, Interval{row.Status, start, end})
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
func mergeTCP(rows []Change) []Change {
	states := map[string]string{}
	var incident string
	var merged []Change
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
		merged = append(merged, Change{Status: status, Since: at, Incident: incident})
	}
	slices.Reverse(merged)
	return merged
}

type Report struct {
	Targets map[string]map[string]Stats `json:"targets"`
	Start   time.Time                   `json:"start"`
	End     time.Time                   `json:"end"`
	Nodes   map[string]map[string]Stats `json:"nodes"`
	Fleet   map[string]*Stats           `json:"fleet"`
}

func Build(ids []string, changes []Change, window time.Duration, now time.Time, gap *time.Time) Report {
	from := now.Add(-window)
	result := Report{Targets: map[string]map[string]Stats{}, Start: from, End: now, Nodes: map[string]map[string]Stats{}, Fleet: map[string]*Stats{"heartbeat": {}, "tcp": {}}}
	by := make(map[seriesKey][]Change)
	ports := map[string]map[string][]Change{}
	for _, c := range changes {
		k := seriesKey{c.Node, c.Source}
		by[k] = append(by[k], c)
		if c.Source == "tcp" {
			if ports[c.Node] == nil {
				ports[c.Node] = map[string][]Change{}
			}
			ports[c.Node][c.Target] = append(ports[c.Node][c.Target], c)
		}
	}
	withGap := func(rows []Change) []Change {
		if last := gap; last != nil && len(rows) > 0 && rows[0].Status != "disabled" {
			return append([]Change{{Status: "unknown", Since: *last}}, rows...)
		}
		return rows
	}
	for _, id := range ids {
		result.Nodes[id] = map[string]Stats{}
		result.Targets[id] = map[string]Stats{}
		for addr, series := range ports[id] {
			if series[0].Status != "disabled" || series[0].Since.After(from) {
				result.Targets[id][addr] = summarize(withGap(series), from, now)
			}
		}
		for src, total := range result.Fleet {
			series := by[seriesKey{id, src}]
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
	return result
}
