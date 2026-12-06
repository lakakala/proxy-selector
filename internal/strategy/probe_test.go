package strategy

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
	"gopkg.in/yaml.v3"

	"proxy-selector/internal/outbound"
)

func TestExpectedStatusParsingAndMatching(t *testing.T) {
	valid := []struct {
		yamlText string
		match    []int
		reject   []int
	}{
		{`"*"`, []int{200, 204, 302, 404, 503}, nil},
		{`204`, []int{204}, []int{200, 302}},
		{`"200/302"`, []int{200, 302}, []int{204, 404}},
		{`"200-299"`, []int{200, 204, 299}, []int{199, 300}},
		{`"200/302/400-503"`, []int{200, 302, 400, 404, 503}, []int{204, 301, 504}},
		{`" 200 / 204 - 206 "`, []int{200, 204, 205, 206}, []int{201, 207}},
	}
	for _, tc := range valid {
		t.Run(tc.yamlText, func(t *testing.T) {
			var es ExpectedStatus
			if err := yaml.Unmarshal([]byte(tc.yamlText), &es); err != nil {
				t.Fatalf("yaml.Unmarshal(%s) error = %v", tc.yamlText, err)
			}
			for _, code := range tc.match {
				if !es.Match(code) {
					t.Fatalf("%s should match %d", tc.yamlText, code)
				}
			}
			for _, code := range tc.reject {
				if es.Match(code) {
					t.Fatalf("%s should reject %d", tc.yamlText, code)
				}
			}
		})
	}

	invalid := []string{`""`, `"   "`, `99`, `600`, `"200//204"`, `"300-200"`, `"200-204-206"`, `"abc"`, `[200]`, `true`}
	for _, raw := range invalid {
		t.Run("invalid_"+raw, func(t *testing.T) {
			var es ExpectedStatus
			if err := yaml.Unmarshal([]byte(raw), &es); err == nil {
				t.Fatalf("yaml.Unmarshal(%s) succeeded, want error", raw)
			}
		})
	}
}

type localHTTPDialer struct {
	dialDelay time.Duration
	dials     atomic.Int32
	udpDials  atomic.Int32
}

func (d *localHTTPDialer) DialTCP(ctx context.Context, dst M.Socksaddr) (net.Conn, error) {
	d.dials.Add(1)
	if d.dialDelay > 0 {
		select {
		case <-time.After(d.dialDelay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return (&net.Dialer{}).DialContext(ctx, "tcp", dst.String())
}

func (d *localHTTPDialer) DialUDP(context.Context, M.Socksaddr) (net.PacketConn, error) {
	d.udpDials.Add(1)
	return nil, errors.New("unexpected UDP dial")
}

func TestProbeHTTPExpectedStatusAndMethod(t *testing.T) {
	var methods []string
	var mu sync.Mutex
	var status atomic.Int32
	status.Store(http.StatusNoContent)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		mu.Lock()
		methods = append(methods, req.Method)
		mu.Unlock()
		w.WriteHeader(int(status.Load()))
	}))
	t.Cleanup(server.Close)

	expected, err := ParseExpectedStatus("204/302")
	if err != nil {
		t.Fatal(err)
	}
	opts := compiledProbe{
		probeType:      ProbeTypeHTTP,
		httpURL:        server.URL,
		method:         http.MethodHead,
		expectedStatus: expected,
	}
	dialer := &localHTTPDialer{}
	if _, err := probeHTTP(t.Context(), dialer, opts); err != nil {
		t.Fatalf("HEAD 204 probe failed: %v", err)
	}
	status.Store(http.StatusFound)
	if _, err := probeHTTP(t.Context(), dialer, opts); err != nil {
		t.Fatalf("HEAD 302 probe failed: %v", err)
	}
	status.Store(http.StatusOK)
	if _, err := probeHTTP(t.Context(), dialer, opts); err == nil {
		t.Fatal("expected HTTP 200 to fail against 204/302")
	}

	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(methods, []string{"HEAD", "HEAD", "HEAD"}) {
		t.Fatalf("observed methods = %v, want 3 HEAD requests", methods)
	}
}

func TestProbeHTTPUnifiedDelay(t *testing.T) {
	t.Run("measures second reused RTT without dial handshake overhead", func(t *testing.T) {
		var reqCount atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			reqCount.Add(1)
			w.WriteHeader(http.StatusNoContent)
		}))
		t.Cleanup(server.Close)

		dialer := &localHTTPDialer{dialDelay: 80 * time.Millisecond}
		base := compiledProbe{
			probeType:      ProbeTypeHTTP,
			httpURL:        server.URL,
			method:         http.MethodGet,
			expectedStatus: defaultExpectedStatus(),
		}
		plain, err := probeHTTP(t.Context(), dialer, base)
		if err != nil {
			t.Fatal(err)
		}
		if plain < 70*time.Millisecond {
			t.Fatalf("non-unified latency = %v, want >= 70ms", plain)
		}

		reqCount.Store(0)
		dialer.dials.Store(0)
		unifiedOpts := base
		unifiedOpts.unifiedDelay = true
		unified, err := probeHTTP(t.Context(), dialer, unifiedOpts)
		if err != nil {
			t.Fatal(err)
		}
		if dialer.dials.Load() != 1 || reqCount.Load() != 2 {
			t.Fatalf("dials = %d, requests = %d, want 1 dial and 2 requests", dialer.dials.Load(), reqCount.Load())
		}
		if unified >= 60*time.Millisecond {
			t.Fatalf("unified latency = %v, want reused RTT below dial delay", unified)
		}
	})

	t.Run("falls back to first latency when server closes connection", func(t *testing.T) {
		var reqCount atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			reqCount.Add(1)
			w.Header().Set("Connection", "close")
			w.WriteHeader(http.StatusNoContent)
		}))
		t.Cleanup(server.Close)

		dialer := &localHTTPDialer{dialDelay: 25 * time.Millisecond}
		opts := compiledProbe{
			probeType:      ProbeTypeHTTP,
			httpURL:        server.URL,
			method:         http.MethodGet,
			expectedStatus: defaultExpectedStatus(),
			unifiedDelay:   true,
		}
		latency, err := probeHTTP(t.Context(), dialer, opts)
		if err != nil {
			t.Fatal(err)
		}
		if reqCount.Load() != 1 || latency < 20*time.Millisecond {
			t.Fatalf("reqCount = %d, latency = %v, want fallback to first request", reqCount.Load(), latency)
		}
	})

	t.Run("fails when second request returns unexpected status", func(t *testing.T) {
		var reqCount atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if reqCount.Add(1) == 1 {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		t.Cleanup(server.Close)

		opts := compiledProbe{
			probeType:      ProbeTypeHTTP,
			httpURL:        server.URL,
			method:         http.MethodGet,
			expectedStatus: defaultExpectedStatus(),
			unifiedDelay:   true,
		}
		if _, err := probeHTTP(t.Context(), &localHTTPDialer{}, opts); err == nil {
			t.Fatal("expected second request HTTP 503 to fail probe")
		}
	})
}

func TestProbeOptionalUDPAndZeroInterval(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)

	opts := DefaultProbeOptions()
	opts.Interval = 0
	opts.Timeout = time.Second
	opts.HTTP.URL = server.URL
	opts.UDPDNS = ""

	stage, err := NewLowestLatency(LowestLatencyOptions{Probe: opts})
	if err != nil {
		t.Fatal(err)
	}
	dialer := &localHTTPDialer{}
	node := testNode("tcp-only", 1)
	node.Dialer = dialer
	stage.UpdateNodes([]outbound.Node{node})

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		stage.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	waitUntil(t, "initial TCP probe", func() bool {
		return len(stage.Select(Request{Protocol: TCP, ReadOnly: true}).Candidates) == 1
	})
	if dialer.udpDials.Load() != 0 {
		t.Fatalf("UDP probe ran %d times when udp_dns was empty", dialer.udpDials.Load())
	}
	// UDP selection reuses TCP health and latency when UDP probing is disabled.
	requireOrder(t, stage.Select(Request{Protocol: UDP, ReadOnly: true}), "tcp-only")

	// Zero interval does not fire periodic probes on its own.
	time.Sleep(60 * time.Millisecond)
	if got := hits.Load(); got != 1 {
		t.Fatalf("probe hits with interval=0s = %d, want 1", got)
	}

	// Explicit QueueProbe still triggers a fresh round.
	stage.QueueProbe()
	waitUntil(t, "manual queued probe", func() bool { return hits.Load() >= 2 })
}

func TestLazyProbeSkipsIdleAndWakesOnSelect(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)

	opts := DefaultProbeOptions()
	opts.Interval = 40 * time.Millisecond
	opts.Timeout = time.Second
	opts.HTTP.URL = server.URL
	opts.UDPDNS = ""
	opts.Lazy = true

	stage, err := NewFailover(FailoverOptions{Probe: opts})
	if err != nil {
		t.Fatal(err)
	}
	node := testNode("lazy-node", 1)
	node.Dialer = &localHTTPDialer{}
	stage.UpdateNodes([]outbound.Node{node})

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		stage.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	// Idle lazy output should not probe on startup, ReadOnly select, or timer ticks.
	_ = stage.Select(Request{Protocol: TCP, ReadOnly: true})
	time.Sleep(110 * time.Millisecond)
	if got := hits.Load(); got != 0 {
		t.Fatalf("idle lazy pool probed %d times, want 0", got)
	}

	// First real Select wakes the lazy pool.
	_ = stage.Select(Request{Protocol: TCP})
	waitUntil(t, "lazy pool woken by Select", func() bool {
		return len(stage.Select(Request{Protocol: TCP, ReadOnly: true}).Candidates) == 1
	})
	afterWake := hits.Load()

	// Without further non-ReadOnly traffic, subsequent interval ticks skip probing.
	time.Sleep(110 * time.Millisecond)
	if got := hits.Load(); got != afterWake {
		t.Fatalf("lazy pool probed while idle after first round: before=%d after=%d", afterWake, got)
	}

	// New real Select after interval elapsed triggers a fresh probe.
	_ = stage.Select(Request{Protocol: TCP})
	waitUntil(t, "lazy pool refreshed after idle interval", func() bool { return hits.Load() > afterWake })
}

func TestMaxFailedTimesTriggersForcedProbeWithCooldown(t *testing.T) {
	var hits atomic.Int32
	var healthyServer atomic.Bool
	healthyServer.Store(true)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		if healthyServer.Load() {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(server.Close)

	opts := DefaultProbeOptions()
	opts.Interval = time.Hour
	opts.Timeout = time.Second
	opts.HTTP.URL = server.URL
	opts.UDPDNS = ""
	opts.MaxFailedTimes = 3

	stage, err := NewFailover(FailoverOptions{Probe: opts})
	if err != nil {
		t.Fatal(err)
	}
	pool := stage.(*failover).probePool
	pool.forcedCooldown = 120 * time.Millisecond

	node := testNode("primary", 1)
	node.Dialer = &localHTTPDialer{}
	stage.UpdateNodes([]outbound.Node{node})

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		stage.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	waitUntil(t, "initial probe", func() bool { return hits.Load() == 1 })
	selected := stage.Select(Request{Protocol: TCP})
	requireOrder(t, selected, "primary")

	// 2 failures followed by 1 success resets the counter and does not trigger a probe.
	selected.OnFailure(selected.Candidates[0])
	selected.OnFailure(selected.Candidates[0])
	selected.OnSuccess(selected.Candidates[0])
	selected.OnFailure(selected.Candidates[0])
	selected.OnFailure(selected.Candidates[0])
	time.Sleep(30 * time.Millisecond)
	if hits.Load() != 1 {
		t.Fatalf("forced probe triggered prematurely: hits=%d", hits.Load())
	}

	// Option B: before probe finishes, node stays healthy until forced probe updates it.
	healthyServer.Store(false)
	selected.OnFailure(selected.Candidates[0]) // 3rd consecutive failure -> triggers forced probe
	waitUntil(t, "forced probe marks node unhealthy", func() bool {
		return hits.Load() == 2 && len(stage.Select(Request{Protocol: TCP, ReadOnly: true}).Candidates) == 0
	})

	// Restore server and manually mark healthy to verify cooldown suppresses immediate re-trigger.
	healthyServer.Store(true)
	healthy(pool, node, TCP, 10*ms)
	selected = stage.Select(Request{Protocol: TCP})
	for range 3 {
		selected.OnFailure(selected.Candidates[0])
	}
	time.Sleep(30 * time.Millisecond)
	if hits.Load() != 2 {
		t.Fatalf("cooldown did not suppress rapid forced probes: hits=%d", hits.Load())
	}
	time.Sleep(120 * time.Millisecond)
	selected.OnFailure(selected.Candidates[0])
	waitUntil(t, "forced probe after cooldown", func() bool { return hits.Load() == 3 })
}

type capturedRecord struct {
	level slog.Level
	msg   string
	attrs map[string]any
}

type captureHandler struct {
	mu      sync.Mutex
	records []capturedRecord
}

func (h *captureHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= slog.LevelInfo
}

func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]any)
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		return true
	})
	h.mu.Lock()
	h.records = append(h.records, capturedRecord{level: r.Level, msg: r.Message, attrs: attrs})
	h.mu.Unlock()
	return nil
}

func (h *captureHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *captureHandler) WithGroup(string) slog.Handler      { return h }

func (h *captureHandler) hasMessage(msg, outputKey string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.records {
		if r.level == slog.LevelInfo && r.msg == msg && r.attrs["output_key"] == outputKey {
			return true
		}
	}
	return false
}

func TestDelayHistoryAndInfoLogging(t *testing.T) {
	handler := &captureHandler{}
	prev := slog.Default()
	slog.SetDefault(slog.New(handler))
	t.Cleanup(func() { slog.SetDefault(prev) })

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)

	opts := DefaultProbeOptions()
	opts.Interval = time.Hour
	opts.Timeout = time.Second
	opts.HTTP.URL = server.URL
	opts.UDPDNS = ""
	opts.MaxFailedTimes = 1

	stage, err := NewFailover(FailoverOptions{Probe: opts})
	if err != nil {
		t.Fatal(err)
	}
	pool := stage.(*failover).probePool
	pool.SetOutputKey("proxy_auto")

	node := testNode("n1", 1)
	node.Dialer = &localHTTPDialer{}
	stage.UpdateNodes([]outbound.Node{node})

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		stage.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	waitUntil(t, "INFO probe logs emitted", func() bool {
		return handler.hasMessage("node health changed", "proxy_auto") &&
			handler.hasMessage("output probe completed", "proxy_auto")
	})

	selected := stage.Select(Request{Protocol: TCP})
	selected.OnFailure(selected.Candidates[0])
	waitUntil(t, "forced probe INFO log emitted", func() bool {
		return handler.hasMessage("forced output probe triggered", "proxy_auto")
	})

	// Record 15 samples and verify history is capped at defaultMaxDelayHistory (10).
	target := resultFor(pool, node)
	for i := range 15 {
		pool.record(target, TCP, time.Duration(i+1)*ms, true, time.Now())
	}
	pool.mu.RLock()
	history := slices.Clone(pool.members[node.Key()].history[TCP])
	latest := pool.members[node.Key()].health[TCP].latency
	pool.mu.RUnlock()
	if len(history) != defaultMaxDelayHistory {
		t.Fatalf("history length = %d, want %d", len(history), defaultMaxDelayHistory)
	}
	if latest != 15*ms || history[len(history)-1].Latency != 15*ms || history[0].Latency != 6*ms {
		t.Fatalf("unexpected history window: latest=%v first=%v last=%v", latest, history[0].Latency, history[len(history)-1].Latency)
	}
	if !strings.Contains(opts.HTTP.ExpectedStatus.String(), "200-299") {
		t.Fatalf("default expected_status = %q, want 200-299", opts.HTTP.ExpectedStatus.String())
	}
}

func waitUntil(t *testing.T, label string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", label)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
