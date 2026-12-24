// Package observer tracks heartbeat and TCP incidents independently per target.
package observer

import (
	"crypto/rand"
	"fmt"
	"time"

	"github.com/NodesMonitor/monitoring/internal/heartbeat"
	"github.com/NodesMonitor/monitoring/internal/probes"
)

type Target struct {
	probes.Target
	Enrolled, Received *time.Time
}

type Key struct{ Node, Source, Target string }
type Observation struct {
	Status   string
	Since    time.Time
	Incident string
}
type States map[Key]Observation

type change struct {
	key             Key
	observation     Observation
	action, eventID string
	detected        time.Time
}

// A batch owns one sweep's working set. Discard it on transaction failure.
type Batch struct {
	States  States
	changes []change
}

func (b *Batch) Gap(last, now time.Time) {
	for k := range b.States {
		b.record(k, "unknown", last, now)
	}
}

// Unknown observations retain an incident until recovery or explicit removal.
func (b *Batch) record(k Key, status string, since, now time.Time) {
	prev, exists := b.States[k]
	if (!exists && status == "disabled") || prev.Status == status {
		return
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

	next := Observation{Status: status, Since: since, Incident: incident}
	if action == "recovered" || action == "disabled" {
		next.Incident = ""
	}
	b.changes = append(b.changes, change{key: k, observation: next, action: action, eventID: incident, detected: now})
	b.States[k] = next
}

func (b *Batch) Update(nodes []Target, p *probes.Scheduler, start, now time.Time) {
	seen := make(map[Key]bool)
	for _, n := range nodes {
		h := Key{n.ID, "heartbeat", ""}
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
			b.record(h, status, since, now)
		}
		for _, addr := range n.Endpoints() {
			t := Key{n.ID, "tcp", addr}
			status, allowed := p.Status(n.Target, addr, start, now)
			if !allowed {
				continue
			}
			seen[t] = true
			b.record(t, status, now, now)
		}
	}
	for k, v := range b.States {
		if !seen[k] && v.Status != "disabled" {
			b.record(k, "disabled", now, now)
		}
	}
}
