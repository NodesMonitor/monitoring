package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"github.com/NodesMonitor/monitoring/internal/heartbeat"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
)

type target struct {
	ID                          string
	Enrolled                    *time.Time
	TCP                         string
	Extra                       []string
	Peer                        string
	Interval, Timeout, Failures int
	Received                    *time.Time
}
type key struct{ Node, Source, Target string }
type observation struct {
	Target, Status string
	Since          time.Time
	Incident       string
}
type states map[key]observation

// Keep an open incident through gaps in our own observations. Only a fresh
// recovery or an explicit configuration change may close it.
func (s states) record(ctx context.Context, tx pgx.Tx, k key, target, status string, since, now time.Time) error {
	prev, exists := s[k]
	if (!exists && status == "disabled") || (prev.Status == status && prev.Target == target) {
		return nil
	}
	// A disabled source is not loaded by the regular sweep. Retire that marker
	// too when a target is re-enabled or an agent enrolls again.
	if _, err := tx.Exec(ctx, `UPDATE observations SET current_state=false WHERE node_id=$1 AND source=$2 AND target=$3 AND current_state`, k.Node, k.Source, k.Target); err != nil {
		return err
	}
	incident := prev.Incident
	action := ""
	if status == "offline" && incident == "" {
		var id [16]byte
		rand.Read(id[:])
		incident = fmt.Sprintf("%x", id)
		action = "open"
	} else if incident != "" && (status == "online" || status == "disabled") {
		action = "recovered"
		if status == "disabled" {
			action = "disabled"
		}
	}
	if action != "" {
		_, err := tx.Exec(ctx, `INSERT INTO event_outbox(incident_id,node_id,source,target,action,effective,detected)
 VALUES($1,$2,$3,$4,$5,$6,$7)`, incident, k.Node, k.Source, target, action, since, now)
		if err != nil {
			return err
		}
		if action != "open" {
			incident = ""
		}
	}
	_, err := tx.Exec(ctx, `INSERT INTO observations(node_id,source,target,status,since,detected_at,incident_id)
 VALUES($1,$2,$3,$4,$5,$6,NULLIF($7,'')::uuid)`, k.Node, k.Source, target, status, since, now, incident)
	if err == nil {
		s[k] = observation{target, status, since, incident}
	}
	return err
}

func (s states) update(ctx context.Context, tx pgx.Tx, nodes []target, p *probes, start, now time.Time) error {
	seen := make(map[key]bool)
	for _, n := range nodes {
		h := key{n.ID, "heartbeat", ""}
		if n.Enrolled != nil && n.Received != nil && !n.Received.Before(*n.Enrolled) {
			seen[h] = true
			status := heartbeat.State(*n.Received, start, now)
			since := now
			switch status {
			case "online":
				since = *n.Received
			case "unstable":
				since = n.Received.Add(heartbeat.Unstable)
			case "offline":
				since = n.Received.Add(heartbeat.Expected)
			}
			if err := s.record(ctx, tx, h, "", status, since, now); err != nil {
				return err
			}
		}
		for _, addr := range n.endpoints() {
			t := key{n.ID, "tcp", addr}
			if !n.permitted(addr, p.allow) {
				continue
			}
			seen[t] = true
			probe := p.results[t]
			if probe.at.Before(start) || now.Sub(probe.at) > probe.stale() {
				probe.status = "unknown"
			}
			if err := s.record(ctx, tx, t, addr, probe.status, now, now); err != nil {
				return err
			}
		}
	}
	for k, v := range s {
		if !seen[k] && v.Status != "disabled" {
			if err := s.record(ctx, tx, k, v.Target, "disabled", now, now); err != nil {
				return err
			}
		}
	}
	return nil
}

func (m *monitor) inspect(ctx context.Context, p *probes, now time.Time, first bool) error {
	rows, err := m.db.Query(ctx, `SELECT n.id::text,n.enrolled_at,n.tcp_target,n.tcp_extra,coalesce(n.peer,''),n.tcp_interval,n.tcp_timeout,n.tcp_failures,l.received_at
 FROM backend.probe_targets() n LEFT JOIN latest l ON l.node_id=n.id`)
	if err != nil {
		return err
	}
	nodes, err := pgx.CollectRows(rows, pgx.RowToStructByPos[target])
	if err != nil {
		return err
	}
	if os.Getenv("TCP_PEER_FROM_NGINX") != "1" {
		for i := range nodes {
			nodes[i].Peer = ""
		}
	}
	p.poll(ctx, nodes, now)
	start := m.observingSince()
	err = pgx.BeginFunc(ctx, m.db, func(tx pgx.Tx) error {
		var last time.Time
		err := tx.QueryRow(ctx, `SELECT checked_at FROM observer_clock FOR UPDATE`).Scan(&last)
		if err != nil && err != pgx.ErrNoRows {
			return err
		}
		if !last.IsZero() && !now.After(last) {
			return nil
		}
		rows, err := tx.Query(ctx, `SELECT node_id::text,source,target,status,since,coalesce(incident_id::text,'')
 FROM observations WHERE current_state AND status<>'disabled'`)
		if err != nil {
			return err
		}
		s := states{}
		for rows.Next() {
			var k key
			var o observation
			if err := rows.Scan(&k.Node, &k.Source, &o.Target, &o.Status, &o.Since, &o.Incident); err != nil {
				rows.Close()
				return err
			}
			k.Target = o.Target
			s[k] = o
		}
		if rows.Err() != nil {
			return rows.Err()
		}
		if !last.IsZero() && (first || now.Sub(last) > 12*time.Second) {
			if !first {
				start = now
			}
			for k, o := range s {
				if err := s.record(ctx, tx, k, o.Target, "unknown", last, now); err != nil {
					return err
				}
			}
		}
		if err := s.update(ctx, tx, nodes, p, start, now); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO observer_clock(checked_at) VALUES($1) ON CONFLICT(singleton) DO UPDATE SET checked_at=excluded.checked_at`, now)
		return err
	})
	if err == nil {
		m.resume.Store(&start)
		m.checked.Store(&now)
	}
	return err
}

func (m *monitor) observingSince() time.Time {
	if t := m.resume.Load(); t != nil {
		return *t
	}
	return m.started
}

// While the sweep is stalled, avoid extending the last known state into the gap.
func (m *monitor) gap(now time.Time) *time.Time {
	if checked := m.checked.Load(); checked != nil && now.Sub(*checked) > 12*time.Second {
		return checked
	}
	return nil
}

func (m *monitor) liveStatus(received, now time.Time) string {
	if m.gap(now) != nil {
		return "unknown"
	}
	return heartbeat.State(received, m.observingSince(), now)
}

func (m *monitor) observe(ctx context.Context) {
	p := &probes{os.Getenv("TCP_TARGETS"), make(map[key]probeResult), dialTCP}
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	first := true
	for {
		check, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := m.inspect(check, p, time.Now().UTC(), first)
		cancel()
		if err != nil {
			log.Printf("observation failed: %v", err)
		} else {
			first = false
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
