package control

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type stubBackend struct {
	status       StatusResponse
	outputs      []OutputStatus
	nodes        []NodeStatus
	nodesErr     error
	probeResults []OutputProbeTriggerResult
	probeErr     error
	subResults   []SubscriptionRefreshResult
	subErr       error
	geoResults   []GeodataRefreshResult
	geoErr       error
	conns        []ConnectionInfo
	closedIDs    map[uint64]bool
	trafficDom   TrafficDomainsResponse
	trafficBkt   TrafficBucketsResponse
	trafficDel   TrafficDeleteResponse
	trafficErr   error

	lastOutputKey     string
	lastHistory       bool
	lastWait          bool
	lastDataset       string
	lastFilter        ConnectionFilter
	lastDomainsQuery  TrafficDomainsQuery
	lastBucketsQuery  TrafficBucketsQuery
	lastDeleteFilter  TrafficDeleteFilter
}

func (b *stubBackend) Status(context.Context) StatusResponse { return b.status }
func (b *stubBackend) Outputs(context.Context) []OutputStatus {
	return b.outputs
}
func (b *stubBackend) Nodes(_ context.Context, outputKey string, includeHistory bool) ([]NodeStatus, error) {
	b.lastOutputKey = outputKey
	b.lastHistory = includeHistory
	return b.nodes, b.nodesErr
}
func (b *stubBackend) Probe(_ context.Context, outputKey string, wait bool) ([]OutputProbeTriggerResult, error) {
	b.lastOutputKey = outputKey
	b.lastWait = wait
	return b.probeResults, b.probeErr
}
func (b *stubBackend) RefreshSubscriptions(_ context.Context, outputKey string) ([]SubscriptionRefreshResult, error) {
	b.lastOutputKey = outputKey
	return b.subResults, b.subErr
}
func (b *stubBackend) RefreshGeodata(_ context.Context, dataset string) ([]GeodataRefreshResult, error) {
	b.lastDataset = dataset
	return b.geoResults, b.geoErr
}
func (b *stubBackend) Connections(_ context.Context, filter ConnectionFilter) []ConnectionInfo {
	b.lastFilter = filter
	return b.conns
}
func (b *stubBackend) CloseConnection(_ context.Context, id uint64) bool {
	return b.closedIDs[id]
}
func (b *stubBackend) CloseConnections(_ context.Context, filter ConnectionFilter) []uint64 {
	b.lastFilter = filter
	var ids []uint64
	for _, c := range b.conns {
		ids = append(ids, c.ID)
	}
	return ids
}
func (b *stubBackend) TrafficDomains(_ context.Context, query TrafficDomainsQuery) (TrafficDomainsResponse, error) {
	b.lastDomainsQuery = query
	return b.trafficDom, b.trafficErr
}
func (b *stubBackend) TrafficBuckets(_ context.Context, query TrafficBucketsQuery) (TrafficBucketsResponse, error) {
	b.lastBucketsQuery = query
	return b.trafficBkt, b.trafficErr
}
func (b *stubBackend) DeleteTraffic(_ context.Context, filter TrafficDeleteFilter) (TrafficDeleteResponse, error) {
	b.lastDeleteFilter = filter
	return b.trafficDel, b.trafficErr
}

func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "psctl-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestServerAndClientRoundTrip(t *testing.T) {
	dir := shortTempDir(t)
	sock := filepath.Join(dir, "control.sock")
	now := time.Now().UTC().Truncate(time.Second)

	backend := &stubBackend{
		status: StatusResponse{
			Version:           "0.6.0",
			PID:               1234,
			StartedAt:         now,
			Uptime:            "10s",
			UptimeNS:          int64(10 * time.Second),
			LogLevel:          "info",
			LogFormat:         "text",
			ControlSocket:     sock,
			ActiveConnections: 1,
		},
		outputs: []OutputStatus{{Key: "main", Type: "url", Strategy: "lowest_latency", NodeCount: 2, TCPHealthy: 2}},
		nodes:   []NodeStatus{{OutputKey: "main", Name: "HK-01", Type: "vmess", Endpoint: "1.2.3.4:443"}},
		probeResults: []OutputProbeTriggerResult{
			{OutputKey: "main", Status: "completed", Rounds: 2, NodeCount: 2, TCPHealthy: 2},
		},
		subResults: []SubscriptionRefreshResult{{OutputKey: "main", Nodes: 3, UpdatedAt: &now}},
		geoResults: []GeodataRefreshResult{{Name: "geosite", Path: "/tmp/geosite", UpdatedAt: &now}},
		conns:      []ConnectionInfo{{ID: 7, Protocol: "tcp", Input: "socks5", SourceIP: "127.0.0.1", SourcePort: 5000, Destination: "example.com:443"}},
		closedIDs:  map[uint64]bool{7: true},
		trafficDom: TrafficDomainsResponse{
			ByOutput: true,
			Summary:  TrafficSummary{UploadBytes: 100, DownloadBytes: 200, TotalBytes: 300, Connections: 2, TotalEntries: 1},
			Entries:  []DomainTrafficEntry{{Domain: "example.com", OutputKey: "main", UploadBytes: 100, DownloadBytes: 200, TotalBytes: 300, Connections: 2, LastSeen: now}},
		},
		trafficBkt: TrafficBucketsResponse{
			Granularity: "day",
			Summary:     TrafficSummary{UploadBytes: 100, DownloadBytes: 200, TotalBytes: 300, Connections: 2, TotalEntries: 1},
			Buckets:     []TrafficBucketEntry{{BucketStart: now.Truncate(time.Hour), UploadBytes: 100, DownloadBytes: 200, TotalBytes: 300, Connections: 2}},
		},
		trafficDel: TrafficDeleteResponse{DeletedRows: 4},
	}

	srv, err := Listen(t.Context(), sock, backend)
	if err != nil {
		t.Fatalf("Listen error = %v", err)
	}
	info, err := os.Lstat(sock)
	if err != nil {
		t.Fatalf("Lstat socket error = %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o660 {
		t.Fatalf("socket mode = %o, want 660", perm)
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	var serveErr error
	go func() {
		defer close(done)
		serveErr = srv.Serve(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	client := NewClient(sock, 5*time.Second)

	st, err := client.Status(t.Context())
	if err != nil || st.Version != "0.6.0" || st.ActiveConnections != 1 {
		t.Fatalf("Status = %+v, %v", st, err)
	}

	outs, err := client.Outputs(t.Context())
	if err != nil || len(outs.Outputs) != 1 || outs.Outputs[0].Key != "main" {
		t.Fatalf("Outputs = %+v, %v", outs, err)
	}

	nodes, err := client.Nodes(t.Context(), "main", true)
	if err != nil || len(nodes.Nodes) != 1 || backend.lastOutputKey != "main" || !backend.lastHistory {
		t.Fatalf("Nodes = %+v, %v (key=%q hist=%v)", nodes, err, backend.lastOutputKey, backend.lastHistory)
	}

	probe, err := client.Probe(t.Context(), "main", true)
	if err != nil || len(probe.Results) != 1 || !backend.lastWait {
		t.Fatalf("Probe = %+v, %v", probe, err)
	}

	subs, err := client.RefreshSubscriptions(t.Context(), "main")
	if err != nil || len(subs.Results) != 1 || subs.Results[0].Nodes != 3 {
		t.Fatalf("RefreshSubscriptions = %+v, %v", subs, err)
	}

	geo, err := client.RefreshGeodata(t.Context(), "geosite")
	if err != nil || len(geo.Results) != 1 || backend.lastDataset != "geosite" {
		t.Fatalf("RefreshGeodata = %+v, %v", geo, err)
	}

	conns, err := client.Connections(t.Context(), ConnectionFilter{Protocol: "tcp", OutputKey: "main"})
	if err != nil || conns.Total != 1 || backend.lastFilter.Protocol != "tcp" || backend.lastFilter.OutputKey != "main" {
		t.Fatalf("Connections = %+v, %v", conns, err)
	}

	closed, err := client.CloseConnection(t.Context(), 7)
	if err != nil || closed.Closed != 1 {
		t.Fatalf("CloseConnection(7) = %+v, %v", closed, err)
	}
	if _, err := client.CloseConnection(t.Context(), 999); err == nil {
		t.Fatal("expected 404 error for missing connection")
	} else if apiErr, ok := err.(*APIError); !ok || apiErr.StatusCode != 404 {
		t.Fatalf("CloseConnection(999) error = %T %v, want APIError 404", err, err)
	}

	if _, err := client.CloseConnections(t.Context(), false, ConnectionFilter{}); err == nil {
		t.Fatal("expected 400 error when closing without all=true or filter")
	}
	closedAll, err := client.CloseConnections(t.Context(), true, ConnectionFilter{})
	if err != nil || closedAll.Closed != 1 {
		t.Fatalf("CloseConnections(all) = %+v, %v", closedAll, err)
	}

	since := now.Add(-24 * time.Hour)
	domResp, err := client.TrafficDomains(t.Context(), TrafficDomainsQuery{
		Since:      &since,
		Suffix:     "example.com",
		OutputKey:  "main",
		TargetType: "domain",
		ByOutput:   false,
		Sort:       "download",
		Limit:      25,
		Offset:     5,
	})
	if err != nil || len(domResp.Entries) != 1 || backend.lastDomainsQuery.ByOutput || backend.lastDomainsQuery.Limit != 25 || backend.lastDomainsQuery.Offset != 5 || backend.lastDomainsQuery.Suffix != "example.com" {
		t.Fatalf("TrafficDomains = %+v, %v (query=%+v)", domResp, err, backend.lastDomainsQuery)
	}

	bktResp, err := client.TrafficBuckets(t.Context(), TrafficBucketsQuery{
		Since:          &since,
		Domain:         "example.com",
		Granularity:    "day",
		TZOffsetSecond: 8 * 3600,
	})
	if err != nil || len(bktResp.Buckets) != 1 || backend.lastBucketsQuery.Granularity != "day" || backend.lastBucketsQuery.TZOffsetSecond != 8*3600 {
		t.Fatalf("TrafficBuckets = %+v, %v (query=%+v)", bktResp, err, backend.lastBucketsQuery)
	}

	if _, err := client.DeleteTraffic(t.Context(), TrafficDeleteFilter{}); err == nil {
		t.Fatal("expected 400 error deleting traffic with empty filter")
	}
	if _, err := client.DeleteTraffic(t.Context(), TrafficDeleteFilter{All: true, Domain: "example.com"}); err == nil {
		t.Fatal("expected 400 error deleting traffic with all=true and domain filter")
	}
	delResp, err := client.DeleteTraffic(t.Context(), TrafficDeleteFilter{Before: &since})
	if err != nil || delResp.DeletedRows != 4 || backend.lastDeleteFilter.Before == nil {
		t.Fatalf("DeleteTraffic = %+v, %v (filter=%+v)", delResp, err, backend.lastDeleteFilter)
	}

	backend.trafficErr = ErrUnavailable
	if _, err := client.TrafficDomains(t.Context(), TrafficDomainsQuery{Limit: 10}); err == nil {
		t.Fatal("expected 503 error when traffic stats unavailable")
	} else if apiErr, ok := err.(*APIError); !ok || apiErr.StatusCode != 503 {
		t.Fatalf("TrafficDomains unavailable err = %T %v, want APIError 503", err, err)
	}
	backend.trafficErr = nil

	// Shut down server and verify socket cleanup.
	cancel()
	<-done
	if serveErr != nil {
		t.Fatalf("Serve error = %v", serveErr)
	}
	if _, err := os.Lstat(sock); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected socket to be removed on shutdown, stat err = %v", err)
	}
}

func TestSocketSafetyChecks(t *testing.T) {
	dir := shortTempDir(t)

	// 1. Refuse overwriting a regular file.
	regular := filepath.Join(dir, "not-a-socket")
	if err := os.WriteFile(regular, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Listen(t.Context(), regular, &stubBackend{}); err == nil || !strings.Contains(err.Error(), "not a Unix socket") {
		t.Fatalf("regular file Listen error = %v", err)
	}

	// 2. Refuse binding when another listener is actively using the socket.
	active := filepath.Join(dir, "active.sock")
	l, err := net.Listen("unix", active)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if _, err := Listen(t.Context(), active, &stubBackend{}); err == nil || !strings.Contains(err.Error(), "already in use") {
		t.Fatalf("active socket Listen error = %v", err)
	}

	// 3. Clean up a stale socket left behind after crash.
	stale := filepath.Join(dir, "stale.sock")
	sl, err := net.Listen("unix", stale)
	if err != nil {
		t.Fatal(err)
	}
	sl.(*net.UnixListener).SetUnlinkOnClose(false)
	_ = sl.Close()
	srv, err := Listen(t.Context(), stale, &stubBackend{})
	if err != nil {
		t.Fatalf("stale socket Listen error = %v", err)
	}
	_ = srv.Close()

	// 4. Reject overly long socket paths cleanly.
	longPath := filepath.Join(dir, strings.Repeat("a", MaxSocketPathLen+5)+".sock")
	if _, err := Listen(t.Context(), longPath, &stubBackend{}); err == nil || !strings.Contains(err.Error(), "too long") {
		t.Fatalf("long path Listen error = %v", err)
	}
}

func TestResolveSocketFromConfigAndDiscover(t *testing.T) {
	dir := shortTempDir(t)

	cfgDefault := filepath.Join(dir, "default.yaml")
	if err := os.WriteFile(cfgDefault, []byte("data: ./mydata\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := ResolveSocketFromConfig(cfgDefault)
	if err != nil || got != filepath.Join(dir, "mydata", DefaultSocketName) {
		t.Fatalf("default ResolveSocketFromConfig = %q, %v", got, err)
	}

	cfgCustom := filepath.Join(dir, "custom.yaml")
	if err := os.WriteFile(cfgCustom, []byte("data: ./mydata\ncontrol:\n  socket: ./run/ctl.sock\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err = ResolveSocketFromConfig(cfgCustom)
	if err != nil || got != filepath.Join(dir, "run", "ctl.sock") {
		t.Fatalf("custom ResolveSocketFromConfig = %q, %v", got, err)
	}

	cfgDisabled := filepath.Join(dir, "disabled.yaml")
	if err := os.WriteFile(cfgDisabled, []byte("data: ./mydata\ncontrol:\n  enabled: false\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ResolveSocketFromConfig(cfgDisabled); err == nil || !strings.Contains(err.Error(), "disabled") {
		t.Fatalf("disabled ResolveSocketFromConfig error = %v", err)
	}

	// DiscoverSocket precedence: explicit > config > env.
	t.Setenv(SocketEnvVar, "/tmp/from-env.sock")
	if got, err := DiscoverSocket("/tmp/explicit.sock", cfgDefault); err != nil || got != "/tmp/explicit.sock" {
		t.Fatalf("explicit DiscoverSocket = %q, %v", got, err)
	}
	if got, err := DiscoverSocket("", cfgDefault); err != nil || got != filepath.Join(dir, "mydata", DefaultSocketName) {
		t.Fatalf("config DiscoverSocket = %q, %v", got, err)
	}
	if got, err := DiscoverSocket("", ""); err != nil || got != "/tmp/from-env.sock" {
		t.Fatalf("env DiscoverSocket = %q, %v", got, err)
	}
}
