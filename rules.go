package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"log"
	"time"

	pb "github.com/NodesMonitor/monitoring/gen/agent/v1"
	"github.com/jackc/pgx/v5"
)

// Each revision starts with an empty timer. Retire active incidents under the
// old configuration in the same transaction that replaces the local snapshot.
func (m *monitor) syncRules(ctx context.Context) error {
	return pgx.BeginTxFunc(ctx, m.db, pgx.TxOptions{IsoLevel: pgx.RepeatableRead}, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `WITH retired AS (
 DELETE FROM active_rules a WHERE NOT EXISTS (
 SELECT FROM backend.enabled_rules() r WHERE a.node_id=r.node_id AND a.source=r.source AND a.revision=r.revision)
 RETURNING *
 )
 INSERT INTO event_outbox(incident_id,node_id,source,target,action,effective,detected)
 SELECT (item.value->>'incident')::uuid,r.node_id,r.source,item.key,'disabled',now(),now()
 FROM retired r CROSS JOIN LATERAL jsonb_each(r.resources) item
 WHERE item.value->>'incident' IS NOT NULL`)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO active_rules(node_id,source,threshold,hold_minutes,revision)
 SELECT r.node_id,r.source,r.threshold,r.hold_minutes,r.revision FROM backend.enabled_rules() r
 WHERE NOT EXISTS (SELECT FROM active_rules a WHERE a.node_id=r.node_id AND a.source=r.source)`)
		return err
	})
}
func (m *monitor) watchRules(ctx context.Context) {
	for {
		check, cancel := context.WithTimeout(ctx, 4*time.Second)
		err := m.syncRules(check)
		cancel()
		if err != nil {
			log.Print("rule refresh failed, retaining last configuration")
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
}

type timerState struct {
	Session    string    `json:"session"`
	Last       time.Time `json:"last"`
	Measured   int64     `json:"measured"`
	Since      time.Time `json:"since"`
	Incident   string    `json:"incident,omitempty"`
	Recovering bool      `json:"recovering"`
}
type rule struct {
	Source             string
	Threshold, Minutes int
	Resources          map[string]timerState
}

func (r rule) readings(s *pb.Sample) map[string]float64 {
	v := map[string]float64{}
	switch r.Source {
	case "cpu":
		if s.CpuPercent != nil {
			v[""] = *s.CpuPercent
		}
	case "ram":
		if s.RamUsedBytes != nil && s.GetRamTotalBytes() > 0 {
			v[""] = 100 * float64(*s.RamUsedBytes) / float64(s.GetRamTotalBytes())
		}
	case "disk":
		for _, fs := range s.Disks.GetFilesystems() {
			if fs.UsedBytes != nil && fs.GetTotalBytes() > 0 {
				v[fs.Mount] = 100 * float64(*fs.UsedBytes) / float64(fs.GetTotalBytes())
			}
		}
	}
	return v
}

// Only advance on distinct measurements. A missing value breaks the streak,
// but cannot resolve an incident without evidence of recovery.
func (r rule) advance(prev timerState, session string, measured int64, now time.Time, value float64) (timerState, string) {
	gap := 45 * time.Second
	if r.Source == "disk" {
		gap = 90 * time.Second
	}
	if prev.Session == session && measured <= prev.Measured {
		return prev, ""
	}
	if prev.Session != session || now.Sub(prev.Last) > gap || measured-prev.Measured > gap.Milliseconds() {
		prev.Since = time.Time{}
		prev.Recovering = false
	}
	prev.Session = session
	prev.Last = now
	prev.Measured = measured
	if value > float64(r.Threshold) {
		prev.Recovering = false
		if prev.Since.IsZero() {
			prev.Since = now
		}
		if prev.Incident == "" && now.Sub(prev.Since) >= time.Duration(r.Minutes)*time.Minute {
			var id [16]byte
			rand.Read(id[:])
			prev.Incident = fmt.Sprintf("%x", id)
			return prev, "open"
		}
	} else {
		prev.Since = time.Time{}
		if prev.Incident != "" {
			if prev.Recovering {
				return prev, "recovered"
			}
			prev.Recovering = true
		}
	}
	return prev, ""
}

func evaluate(ctx context.Context, tx pgx.Tx, s *pb.Sample, now time.Time) error {
	rows, err := tx.Query(ctx, `SELECT source,threshold,hold_minutes,resources FROM active_rules
 WHERE node_id=$1 ORDER BY source FOR UPDATE`, s.NodeId)
	if err != nil {
		return err
	}
	rules, err := pgx.CollectRows(rows, pgx.RowToStructByPos[rule])
	if err != nil {
		return err
	}
	for _, r := range rules {
		measured := s.MeasuredUnixMs
		if r.Source == "disk" {
			if s.Disks == nil {
				continue
			}
			measured = s.Disks.MeasuredUnixMs
		}
		readings := r.readings(s)
		for name, prev := range r.Resources {
			if _, ok := readings[name]; !ok {
				if prev.Incident == "" {
					delete(r.Resources, name)
				} else {
					prev.Since = time.Time{}
					prev.Recovering = false
					r.Resources[name] = prev
				}
			}
		}
		for name, value := range readings {
			next, action := r.advance(r.Resources[name], s.SessionId, measured, now, value)
			if action != "" {
				since := next.Since
				if action == "recovered" {
					since = now
				}
				_, err = tx.Exec(ctx, `INSERT INTO event_outbox(incident_id,node_id,source,target,action,effective,detected,reading,threshold,hold_minutes)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`, next.Incident, s.NodeId, r.Source, name, action, since, now, value, r.Threshold, r.Minutes)
				if err != nil {
					return err
				}
				if action == "recovered" {
					next.Incident = ""
					next.Recovering = false
				}
			}
			r.Resources[name] = next
		}
		_, err = tx.Exec(ctx, "UPDATE active_rules SET resources=$3 WHERE node_id=$1 AND source=$2", s.NodeId, r.Source, r.Resources)
		if err != nil {
			return err
		}
	}
	return nil
}
