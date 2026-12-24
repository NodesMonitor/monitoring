package probes

import (
	"context"
	"net"
	"net/netip"
	"sort"
	"strings"
	"time"
)

type Target struct {
	ID                          string
	TCP                         string
	Extra                       []string
	Peer                        string
	Interval, Timeout, Failures int
}

type key struct{ node, endpoint string }

func New(allow string, check func(context.Context, string, time.Duration) string) *Scheduler {
	if check == nil {
		check = dialTCP
	}
	return &Scheduler{allow: allow, results: make(map[key]probeResult), check: check}
}

func (p *Scheduler) Status(n Target, addr string, start, now time.Time) (string, bool) {
	if !n.permitted(addr, p.allow) {
		return "", false
	}
	r := p.results[key{n.ID, addr}]
	if r.at.IsZero() || r.at.Before(start) || now.Sub(r.at) > r.stale() {
		return "unknown", true
	}
	return r.status, true
}

// PublicPeer only accepts literal, globally routable addresses.
func PublicPeer(host string) bool {
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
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
	return true
}
func containsEndpoint(target, list string) bool {
	for _, approved := range strings.Split(list, ",") {
		if target == approved {
			return true
		}
	}
	return false
}

type policy struct {
	Interval, Timeout, Failures int
}
type probeResult struct {
	policy
	at       time.Time
	status   string
	failures int
}
type Scheduler struct {
	allow   string
	results map[key]probeResult
	check   func(context.Context, string, time.Duration) string
}

func dialTCP(ctx context.Context, target string, timeout time.Duration) string {
	d := net.Dialer{Timeout: timeout}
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

func (n Target) permitted(endpoint, list string) bool {
	addr, err := netip.ParseAddrPort(endpoint)
	if err != nil || addr.String() != endpoint || addr.Port() == 0 || !PublicPeer(addr.Addr().String()) {
		return false
	}
	return containsEndpoint(endpoint, list) || n.Peer == addr.Addr().String()
}
func (n Target) Endpoints() []string {
	if n.TCP == "" {
		return nil
	}
	return append([]string{n.TCP}, n.Extra...)
}
func (n Target) settings() policy {
	return policy{n.Interval, n.Timeout, n.Failures}
}
func (p policy) stale() time.Duration { return time.Duration(p.Interval+15) * time.Second }
func (r probeResult) next(status string, now time.Time) probeResult {
	if now.Sub(r.at) > r.stale() {
		r.failures = 0
		r.status = "unknown"
	}
	r.at = now
	if status != "offline" {
		r.status = status
		r.failures = 0
		return r
	}
	r.failures++
	switch {
	case r.failures >= r.Failures:
		r.status = "offline"
	case r.status == "online" || r.status == "unstable":
		r.status = "unstable"
	default:
		r.status = "unknown"
	}
	return r
}

// Each node has independent consecutive failures. Coalesce identical due dials.
func (p *Scheduler) Poll(ctx context.Context, nodes []Target, now time.Time) {
	type dial struct {
		endpoint string
		timeout  int
	}
	due := map[dial][]key{}
	oldest := map[dial]time.Time{}
	active := map[key]bool{}
	for _, n := range nodes {
		for _, addr := range n.Endpoints() {
			k := key{n.ID, addr}
			if active[k] || !n.permitted(addr, p.allow) {
				continue
			}
			active[k] = true
			cfg := n.settings()
			r := p.results[k]
			if r.policy != cfg {
				r = probeResult{policy: cfg, status: "unknown"}
				p.results[k] = r
			}
			if now.Sub(r.at) < time.Duration(cfg.Interval)*time.Second {
				continue
			}
			d := dial{addr, cfg.Timeout}
			if len(due[d]) == 0 || r.at.Before(oldest[d]) {
				oldest[d] = r.at
			}
			due[d] = append(due[d], k)
		}
	}
	for k := range p.results {
		if !active[k] {
			delete(p.results, k)
		}
	}
	queue := make([]dial, 0, len(due))
	for d := range due {
		queue = append(queue, d)
	}
	sort.Slice(queue, func(i, j int) bool { return oldest[queue[i]].Before(oldest[queue[j]]) })
	type result struct {
		d      dial
		status string
	}
	ch := make(chan result, 32)
	queue = queue[:min(len(queue), cap(ch))]
	for _, d := range queue {
		go func() { ch <- result{d, p.check(ctx, d.endpoint, time.Duration(d.timeout)*time.Second)} }()
	}
	for range queue {
		res := <-ch
		for _, k := range due[res.d] {
			p.results[k] = p.results[k].next(res.status, now)
		}
	}
}
