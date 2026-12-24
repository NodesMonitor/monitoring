package probes

import (
	"context"
	"net"
	"testing"
	"time"
)

func TestTCPConnection(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	defer listener.Close()
	if dialTCP(context.Background(), addr, time.Second) != "online" {
		t.Fatal("expected open port")
	}
	listener.Close()
	if dialTCP(context.Background(), addr, time.Second) != "offline" {
		t.Fatal("expected closed port")
	}
}

func TestAllowedProbes(t *testing.T) {
	for _, bad := range []string{"127.0.0.1:80", "[::1]:80", "[::ffff:7f00:1]:80", "[64:ff9b::a00:1]:80", "10.0.0.2:443", "169.254.169.254:80", "172.16.0.2:90", "192.168.10.3:90", "redis:6379", "100.64.0.1:90", "[fc00::1]:90", "[fe80::1%eth0]:80", "198.18.0.1:33", "192.0.2.1:443", "1.1.1.1:0"} {
		if (Target{}).permitted(bad, bad) {
			t.Fatal(bad)
		}
	}
	if (Target{}).permitted("1.1.1.1:80", "1.1.1.1:443") || !(Target{}).permitted("[2606:4700:4700::1111]:443", "[2606:4700:4700::1111]:443") {
		t.Fatal("allowlist")
	}
}

func TestTCPPolicy(t *testing.T) {
	a, b := "1.1.1.1:443", "1.1.1.1:8443"
	n := Target{ID: "test", Peer: "1.1.1.1", TCP: a, Extra: []string{b}, Interval: 60, Timeout: 2, Failures: 3}
	if n.permitted("1.0.0.1:443", "") || n.permitted("127.0.0.1:443", "127.0.0.1:443") {
		t.Fatal("unapproved address")
	}
	count := 0
	p := Scheduler{"", map[key]probeResult{}, func(_ context.Context, addr string, d time.Duration) string {
		if d != 2*time.Second {
			t.Errorf("timeout %v", d)
		}
		if addr == a {
			return "online"
		}
		count++
		if count == 1 || count == 5 {
			return "online"
		}
		return "offline"
	}}
	start := time.Now()
	for _, tc := range []struct {
		sec  int
		want string
	}{{0, "online"}, {59, "online"}, {60, "unstable"}, {90, "unstable"}, {120, "unstable"}, {180, "offline"}, {240, "online"}} {
		p.Poll(context.Background(), []Target{n, n}, start.Add(time.Duration(tc.sec)*time.Second))
		if p.results[key{n.ID, a}].status != "online" || p.results[key{n.ID, b}].status != tc.want {
			t.Fatal(tc, p.results)
		}
	}
	if count != 5 {
		t.Fatal(count)
	}
	n.Peer = "1.0.0.1"
	p.Poll(context.Background(), []Target{n}, start.Add(300*time.Second))
	if len(p.results) != 0 {
		t.Fatal("stale authorization")
	}
}
