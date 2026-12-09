package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"proxy-selector/internal/control"
)

type cliTestBackend struct {
	status       control.StatusResponse
	outputs      []control.OutputStatus
	nodes        []control.NodeStatus
	probeResults []control.OutputProbeTriggerResult
	subResults   []control.SubscriptionRefreshResult
	geoResults   []control.GeodataRefreshResult
	conns        []control.ConnectionInfo
	closedIDs    map[uint64]bool
}

func (b *cliTestBackend) Status(context.Context) control.StatusResponse { return b.status }
func (b *cliTestBackend) Outputs(context.Context) []control.OutputStatus {
	return b.outputs
}
func (b *cliTestBackend) Nodes(context.Context, string, bool) ([]control.NodeStatus, error) {
	return b.nodes, nil
}
func (b *cliTestBackend) Probe(context.Context, string, bool) ([]control.OutputProbeTriggerResult, error) {
	return b.probeResults, nil
}
func (b *cliTestBackend) RefreshSubscriptions(context.Context, string) ([]control.SubscriptionRefreshResult, error) {
	return b.subResults, nil
}
func (b *cliTestBackend) RefreshGeodata(context.Context, string) ([]control.GeodataRefreshResult, error) {
	return b.geoResults, nil
}
func (b *cliTestBackend) Connections(context.Context, control.ConnectionFilter) []control.ConnectionInfo {
	return b.conns
}
func (b *cliTestBackend) CloseConnection(_ context.Context, id uint64) bool {
	return b.closedIDs[id]
}
func (b *cliTestBackend) CloseConnections(context.Context, control.ConnectionFilter) []uint64 {
	var ids []uint64
	for _, c := range b.conns {
		ids = append(ids, c.ID)
	}
	return ids
}

func startTestControlServer(t *testing.T, backend control.Backend) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "psctl-cli-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "control.sock")
	srv, err := control.Listen(t.Context(), sock, backend)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return sock
}

func TestCLIVersionAndHelp(t *testing.T) {
	orig := version
	version = "0.6.0"
	t.Cleanup(func() { version = orig })

	var stdout, stderr bytes.Buffer
	if err := runCLI(t.Context(), []string{"-version"}, &stdout, &stderr); err != nil {
		t.Fatalf("-version error = %v", err)
	}
	if stdout.String() != "0.6.0\n" {
		t.Fatalf("stdout = %q, want 0.6.0", stdout.String())
	}

	stdout.Reset()
	if err := runCLI(t.Context(), []string{"help"}, &stdout, &stderr); err != nil {
		t.Fatalf("help error = %v", err)
	}
	if !strings.Contains(stdout.String(), "proxy-selector-ctl") {
		t.Fatalf("unexpected help output: %q", stdout.String())
	}
}

func TestCLICommandsTextAndJSON(t *testing.T) {
	now := time.Now()
	backend := &cliTestBackend{
		status: control.StatusResponse{
			Version:           "0.6.0",
			PID:               42,
			StartedAt:         now.Add(-5 * time.Second),
			Uptime:            "5s",
			LogLevel:          "info",
			LogFormat:         "text",
			ControlSocket:     "/tmp/control.sock",
			ActiveConnections: 1,
			Inputs:            []control.InputStatus{{Group: 0, Type: "mixed", Address: "127.0.0.1:7890"}},
			Outputs:           []control.OutputStatus{{Key: "main", Type: "url", Strategy: "lowest_latency", NodeCount: 2, TCPHealthy: 2, BestTCPNode: "HK-01", BestTCPLatencyMS: 32.5, Rounds: 3, LastRoundEnd: &now}},
			Geodata:           []control.GeodataStatus{{Name: "geosite", Path: "/var/lib/proxy-selector/geodata/geosite", UpdatedAt: &now}},
		},
		outputs: []control.OutputStatus{{Key: "main", Type: "url", Strategy: "lowest_latency", NodeCount: 2, TCPHealthy: 2, BestTCPNode: "HK-01", BestTCPLatencyMS: 32.5}},
		nodes: []control.NodeStatus{{
			OutputKey: "main",
			Name:      "HK-01",
			Type:      "vless",
			Endpoint:  "203.0.113.10:443",
			TCP: &control.ProtocolHealthStatus{
				Tested:              true,
				Healthy:             true,
				Eligible:            true,
				LatencyMS:           32.5,
				JitterMS:            2.1,
				DownloadBytesPerSec: 12_500_000,
				History:             []control.DelaySampleStatus{{Time: now, OK: true, LatencyMS: 32.5}},
			},
		}},
		probeResults: []control.OutputProbeTriggerResult{{OutputKey: "main", Status: "completed", Rounds: 4, NodeCount: 2, TCPHealthy: 2}},
		subResults:   []control.SubscriptionRefreshResult{{OutputKey: "main", Nodes: 5, UpdatedAt: &now}},
		geoResults:   []control.GeodataRefreshResult{{Name: "geosite", Path: "/tmp/geosite", UpdatedAt: &now}},
		conns: []control.ConnectionInfo{{
			ID: 11, Protocol: "tcp", Input: "mixed", InputProtocol: "http", HTTPMethod: "CONNECT",
			SourceIP: "192.0.2.5", SourcePort: 54321, Domain: "example.com", Destination: "example.com:443",
			Rule: "routers[0]:all", OutputKey: "main", Node: "HK-01", UploadBytes: 2048, DownloadBytes: 4096, Duration: "3.2s",
		}},
		closedIDs: map[uint64]bool{11: true},
	}
	sock := startTestControlServer(t, backend)

	for _, tc := range []struct {
		name         string
		args         []string
		wantContains []string
		wantJSON     bool
	}{
		{"status text", []string{"-s", sock, "status"}, []string{"Version:", "0.6.0", "127.0.0.1:7890", "HK-01", "geosite"}, false},
		{"status json", []string{"-s", sock, "status", "--json"}, []string{`"version": "0.6.0"`}, true},
		{"outputs text", []string{"-s", sock, "outputs"}, []string{"main", "lowest_latency", "32.5ms"}, false},
		{"nodes with history after positional", []string{"-s", sock, "nodes", "main", "--history"}, []string{"HK-01", "100.0Mbps", "History [main / HK-01]"}, false},
		{"probe wait after positional", []string{"-s", sock, "probe", "main", "--wait"}, []string{"main", "completed"}, false},
		{"refresh sub", []string{"-s", sock, "refresh", "sub", "main"}, []string{"main", "5"}, false},
		{"refresh geo", []string{"-s", sock, "refresh", "geo", "geosite"}, []string{"geosite"}, false},
		{"conns default list", []string{"-s", sock, "conns"}, []string{"11", "mixed(http)/CONNECT", "192.0.2.5:54321", "example.com:443", "2.0KiB", "4.0KiB"}, false},
		{"conns close by id", []string{"-s", sock, "conns", "close", "11"}, []string{"Closed 1 connection(s): 11"}, false},
		{"conns close all json", []string{"-s", sock, "conns", "close", "--all", "--json"}, []string{`"closed": 1`}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if err := runCLI(t.Context(), tc.args, &stdout, &stderr); err != nil {
				t.Fatalf("runCLI(%v) error = %v (stderr=%q)", tc.args, err, stderr.String())
			}
			out := stdout.String()
			for _, sub := range tc.wantContains {
				if !strings.Contains(out, sub) {
					t.Errorf("output missing %q:\n%s", sub, out)
				}
			}
			if tc.wantJSON {
				var parsed map[string]any
				if err := json.Unmarshal(stdout.Bytes(), &parsed); err != nil {
					t.Fatalf("expected valid JSON output, got error %v:\n%s", err, out)
				}
			}
		})
	}

	// Closing a nonexistent ID returns a non-zero error.
	var stdout, stderr bytes.Buffer
	if err := runCLI(t.Context(), []string{"-s", sock, "conns", "close", "999"}, &stdout, &stderr); err == nil {
		t.Fatal("expected error closing missing connection ID")
	}
}
