package main

import (
	"context"
	"errors"
	"log"
	"os"
	"time"

	"github.com/NodesMonitor/monitoring/internal/heartbeat"
	"github.com/NodesMonitor/monitoring/internal/observer"
	"github.com/NodesMonitor/monitoring/internal/probes"
)

var errNoSnapshot = errors.New("waiting for configuration")

func (m *monitor) inspect(ctx context.Context, o observer.Observer, now time.Time, first bool) error {
	snapshot, fresh := m.configuration.Current(now)
	if snapshot == nil {
		return errNoSnapshot
	}
	start, err := o.Inspect(ctx, snapshot, fresh, m.observingSince(), now, first)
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
	if checked := m.checked.Load(); checked != nil && now.Sub(*checked) > observer.GapLimit {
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
	o := observer.Observer{
		DB:        m.db,
		Probes:    probes.New(os.Getenv("TCP_TARGETS"), nil),
		TrustPeer: os.Getenv("TCP_PEER_FROM_NGINX") == "1",
	}
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	first := true
	for {
		check, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := m.inspect(check, o, time.Now().UTC(), first)
		cancel()
		if err == nil {
			first = false
		} else if !errors.Is(err, errNoSnapshot) {
			log.Printf("observation failed: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
