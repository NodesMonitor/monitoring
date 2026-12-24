// Package heartbeat evaluates agent freshness independently of external probes.
package heartbeat

import "time"

const (
	Expected = 30 * time.Second
	Unstable = 45 * time.Second
	Offline  = 90 * time.Second
)

func State(received, started, now time.Time) string {
	switch {
	case received.IsZero():
		return "waiting"
	case received.Before(started):
		return "unknown"
	case now.Sub(received) >= Offline:
		return "offline"
	case now.Sub(received) >= Unstable:
		return "unstable"
	default:
		return "online"
	}
}
