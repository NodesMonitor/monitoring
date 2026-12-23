package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	pb "github.com/NodesMonitor/monitoring/gen/agent/v1"
	common "github.com/NodesMonitor/monitoring/gen/common/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

// Only run on an empty, disposable Compose project with its own Nginx.
func TestThresholdsThroughNginx(t *testing.T) {
	if os.Getenv("NM_RULE_TEST") != "1" {
		t.Skip("requires isolated panel")
	}
	ca, err := os.ReadFile("/run/local.crt")
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		t.Fatal("missing test certificate")
	}
	admin, err := os.ReadFile("/run/admin")
	if err != nil {
		t.Fatal(err)
	}
	api := http.Client{Timeout: 6 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, ServerName: "localhost"}}}
	var session *http.Cookie
	call := func(path string, data, out any) {
		t.Helper()
		verb := "GET"
		var body bytes.Buffer
		if data != nil {
			verb = "POST"
			json.NewEncoder(&body).Encode(data)
		}
		req, _ := http.NewRequest(verb, "https://nginx/api/"+path, &body)
		req.Host = "localhost"
		req.Header.Set("X-NM-Request", "1")
		req.Header.Set("Content-Type", "application/json")
		if session != nil {
			req.AddCookie(session)
		}
		resp, err := api.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			t.Fatalf("%s: %s", path, resp.Status)
		}
		if path == "login" {
			session = resp.Cookies()[0]
		}
		if out != nil {
			if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
				t.Fatal(err)
			}
		}
	}
	call("login", map[string]string{"login": "admin", "password": strings.TrimSpace(string(admin))}, nil)
	defer call("logout", struct{}{}, nil)
	var nodes []any
	var channel struct {
		Chat string `json:"chat_id"`
	}
	call("nodes", nil, &nodes)
	call("notifications", nil, &channel)
	if len(nodes) != 0 || channel.Chat != "" {
		t.Fatal("requires empty test project")
	}
	var previous map[string]map[string]any
	call("rules", nil, &previous)
	for source, config := range previous {
		defer call("rules/"+source, config, nil)
		call("rules/"+source, map[string]any{"enabled": true, "threshold": 90, "hold_minutes": 0}, nil)
	}
	var node struct{ ID, Token string }
	call("nodes", map[string]string{"name": "Threshold test"}, &node)
	defer call("nodes/"+node.ID+"/delete", struct{}{}, nil)
	conn, err := grpc.NewClient("dns:///nginx:443", grpc.WithTransportCredentials(credentials.NewClientTLSFromCert(roots, "agent.nodemonitor.test")))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client := pb.NewTelemetryClient(conn)
	key, err := client.Register(ctx, &common.Enrollment{NodeId: node.ID, Token: strings.TrimPrefix(node.Token, node.ID+".")})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(7 * time.Second)
	stream, err := client.Connect(metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+key.Key))
	if err != nil {
		t.Fatal(err)
	}
	send := func(seq uint64, value uint64, historical bool) {
		now := time.Now().UnixMilli()
		sample := &pb.Sample{NodeId: node.ID, SessionId: "test", AgentVersion: "test", MeasuredUnixMs: now, Sequence: seq,
			Historical: historical, CpuPercent: new(float64(value)), RamUsedBytes: &value, RamTotalBytes: new(uint64(100)),
			Disks: &pb.DiskSample{MeasuredUnixMs: now, Filesystems: []*pb.Filesystem{{Mount: "/", TotalBytes: new(uint64(100)), UsedBytes: &value, AvailableBytes: new(100 - value)}}}}
		if err := stream.Send(sample); err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Recv(); err != nil {
			t.Fatal(err)
		}
	}
	expect := func(cpu, ram, disk string) {
		t.Helper()
		var got map[string]string
		for i := 0; i < 16; i++ {
			var events []struct {
				Source, Resolution string
				Reading, Threshold float64
			}
			call("incidents", nil, &events)
			got = map[string]string{}
			for _, e := range events {
				if e.Reading != 99 || e.Threshold != 90 {
					t.Fatal("bad incident details")
				}
				got[e.Source] = e.Resolution
			}
			if len(events) == 3 && len(got) == 3 && got["cpu"] == cpu && got["ram"] == ram && got["disk"] == disk {
				return
			}
			time.Sleep(time.Second)
		}
		t.Fatal(fmt.Sprint(got))
	}
	send(1, 99, false)
	expect("", "", "")
	send(2, 20, false)
	send(3, 10, true)
	call("rules/cpu", map[string]any{"enabled": false, "threshold": 90, "hold_minutes": 0}, nil)
	expect("disabled", "", "")
	send(4, 20, false)
	expect("disabled", "recovered", "recovered")
}
