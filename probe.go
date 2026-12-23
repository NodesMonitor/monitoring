package main

import (
	"context"
	"net"
	"net/netip"
	"strings"
	"time"
)

// Require an exact operator-approved IP:port. Never resolve a user-supplied host.
func permitted(target, list string) bool {
	addr, err := netip.ParseAddrPort(target)
	if err != nil || addr.String() != target || addr.Port() == 0 {
		return false
	}
	ip := addr.Addr()
	if ip.Zone() != "" || !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.Is4In6() {
		return false
	}
	if ip.Is6() && !netip.MustParsePrefix("2000::/3").Contains(ip) {
		return false
	}
	for _, prefix := range []string{"0.0.0.0/8", "100.64.0.0/10", "169.254.0.0/16", "192.0.0.0/24", "192.0.2.0/24", "192.88.99.0/24", "198.18.0.0/15", "198.51.100.0/24", "203.0.113.0/24", "240.0.0.0/4", "2001::/23", "2001:db8::/32", "2002::/16", "3fff::/20"} {
		if netip.MustParsePrefix(prefix).Contains(ip) {
			return false
		}
	}
	for _, approved := range strings.Split(list, ",") {
		if target == approved {
			return true
		}
	}
	return false
}

type probeResult struct {
	at     time.Time
	status string
}
type probes struct {
	allow   string
	results map[string]probeResult
	check   func(context.Context, string) string
}

func dialTCP(ctx context.Context, target string) string {
	d := net.Dialer{Timeout: 3 * time.Second}
	c, err := d.DialContext(ctx, "tcp", target)
	if err != nil {
		if ctx.Err() != nil {
			return "unknown"
		}
		return "offline"
	}
	c.Close()
	return "online"
}

// Share one result per endpoint, bound concurrency and never queue stale checks.
func (p *probes) poll(ctx context.Context, targets []target, now time.Time) {
	due := make(map[string]bool)
	for _, n := range targets {
		if permitted(n.TCP, p.allow) && now.Sub(p.results[n.TCP].at) >= 30*time.Second {
			due[n.TCP] = true
		}
	}
	type result struct{ endpoint, status string }
	ch := make(chan result, 32)
	count := 0
	for endpoint := range due {
		if count >= cap(ch) {
			break
		}
		count++
		go func() { ch <- result{endpoint, p.check(ctx, endpoint)} }()
	}
	for range count {
		r := <-ch
		p.results[r.endpoint] = probeResult{now, r.status}
	}
}
