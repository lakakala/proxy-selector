package strategy

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/outbound"
	"proxy-selector/internal/speedtest"
)

func startLocalSpeedtestServer(t *testing.T, token string) *speedtest.Server {
	t.Helper()
	cfg := speedtest.DefaultServerConfig()
	cfg.Listen = "127.0.0.1:0"
	cfg.Token = token
	srv, err := speedtest.Listen(t.Context(), cfg)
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
	return srv
}

type shapedConn struct {
	net.Conn
	readBPS float64
	mu      sync.Mutex
	next    time.Time
}

func (c *shapedConn) Read(p []byte) (int, error) {
	if c.readBPS > 0 && len(p) > 8192 {
		p = p[:8192]
	}
	n, err := c.Conn.Read(p)
	if n > 0 && c.readBPS > 0 {
		c.mu.Lock()
		now := time.Now()
		if c.next.IsZero() || c.next.Before(now) {
			c.next = now
		}
		c.next = c.next.Add(time.Duration(float64(n) / c.readBPS * float64(time.Second)))
		wait := time.Until(c.next)
		c.mu.Unlock()
		if wait > 0 {
			time.Sleep(wait)
		}
	}
	return n, err
}

type speedtestDialer struct {
	dialDelay  time.Duration
	readBPS    float64
	fail       atomic.Bool
	dials      atomic.Int32
	active     *atomic.Int32
	maxActive  *atomic.Int32
	onDial     func()
}

func (d *speedtestDialer) DialTCP(ctx context.Context, dst M.Socksaddr) (net.Conn, error) {
	d.dials.Add(1)
	if d.onDial != nil {
		d.onDial()
	}
	if d.fail.Load() {
		return nil, errors.New("dialer down")
	}
	if d.dialDelay > 0 {
		select {
		case <-time.After(d.dialDelay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", dst.String())
	if err != nil {
		return nil, err
	}
	var conn net.Conn = raw
	if d.readBPS > 0 {
		conn = &shapedConn{Conn: raw, readBPS: d.readBPS}
	}
	if d.active != nil && d.maxActive != nil {
		cur := d.active.Add(1)
		for {
			prev := d.maxActive.Load()
			if cur <= prev || d.maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		return &trackingConn{Conn: conn, active: d.active}, nil
	}
	return conn, nil
}

func (d *speedtestDialer) DialUDP(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, errors.New("udp disabled in dialer")
}

type trackingConn struct {
	net.Conn
	active *atomic.Int32
	once   sync.Once
}

func (c *trackingConn) Close() error {
	c.once.Do(func() { c.active.Add(-1) })
	return c.Conn.Close()
}

func TestHighestBandwidthSortingToleranceAndThresholds(t *testing.T) {
	opts := DefaultProbeOptions()
	opts.Type = ProbeTypeSpeedtest
	opts.Timeout = 10 * time.Second
	opts.UDPDNS = ""
	opts.Speedtest.Server = "127.0.0.1:9090"
	opts.Speedtest.Token = "secret"
	opts.Speedtest.DownloadBytes = speedtest.ByteSize(1 << 20)
	opts.Speedtest.DownloadDuration = time.Second

	stage, err := NewHighestBandwidth(HighestBandwidthOptions{
		Probe:        opts,
		MaxLatency:   100 * ms,
		MinBandwidth: speedtest.Bandwidth(2_000_000), // 16 Mbps
		Tolerance:    speedtest.Bandwidth(1_000_000), // 8 Mbps
	})
	if err != nil {
		t.Fatal(err)
	}
	hb := stage.(*highestBandwidth)
	a, b, c, d := testNode("a", 1), testNode("b", 2), testNode("c-slow-bw", 3), testNode("d-high-lat", 4)
	stage.UpdateNodes([]outbound.Node{a, b, c, d})

	now := time.Now()
	hb.recordMetrics(resultFor(hb.probePool, a), TCP, ProbeMetrics{Latency: 40 * ms, DownloadBytesPerSec: 5_000_000}, true, now)
	hb.recordMetrics(resultFor(hb.probePool, b), TCP, ProbeMetrics{Latency: 20 * ms, DownloadBytesPerSec: 5_000_000}, true, now)
	hb.recordMetrics(resultFor(hb.probePool, c), TCP, ProbeMetrics{Latency: 10 * ms, DownloadBytesPerSec: 1_500_000}, true, now)
	hb.recordMetrics(resultFor(hb.probePool, d), TCP, ProbeMetrics{Latency: 150 * ms, DownloadBytesPerSec: 9_000_000}, true, now)

	// c filtered out by min_bandwidth; d filtered out by max_latency; equal bandwidth breaks tie by lower latency (b < a).
	requireOrder(t, stage.Select(Request{Protocol: TCP, ReadOnly: true}), "b", "a")
	requireOrder(t, stage.Select(Request{Protocol: TCP}), "b", "a") // pins b

	// a improves to 6_000_000 (diff = 1_000_000 <= tolerance 1_000_000) -> keeps pinned b.
	hb.recordMetrics(resultFor(hb.probePool, a), TCP, ProbeMetrics{Latency: 40 * ms, DownloadBytesPerSec: 6_000_000}, true, now)
	requireOrder(t, stage.Select(Request{Protocol: TCP}), "b", "a")

	// a improves to 6_000_001 (diff > tolerance) -> switches pin to a.
	hb.recordMetrics(resultFor(hb.probePool, a), TCP, ProbeMetrics{Latency: 40 * ms, DownloadBytesPerSec: 6_000_001}, true, now)
	requireOrder(t, stage.Select(Request{Protocol: TCP}), "a", "b")

	// UDP with udp_dns="" reuses TCP health and bandwidth ordering.
	requireOrder(t, stage.Select(Request{Protocol: UDP, ReadOnly: true}), "a", "b")
}

func TestMinBandwidthWithActiveUDPDNS(t *testing.T) {
	opts := DefaultProbeOptions()
	opts.Type = ProbeTypeSpeedtest
	opts.Timeout = 10 * time.Second
	opts.UDPDNS = "1.1.1.1:53"
	opts.Speedtest.Server = "127.0.0.1:9090"
	opts.Speedtest.Token = "secret"
	opts.Speedtest.DownloadBytes = speedtest.ByteSize(1 << 20)
	opts.Speedtest.DownloadDuration = time.Second

	stage, err := NewHighestBandwidth(HighestBandwidthOptions{
		Probe:        opts,
		MinBandwidth: speedtest.Bandwidth(2_000_000),
	})
	if err != nil {
		t.Fatal(err)
	}
	hb := stage.(*highestBandwidth)
	fast, slow := testNode("fast", 1), testNode("slow", 2)
	stage.UpdateNodes([]outbound.Node{fast, slow})

	now := time.Now()
	hb.recordMetrics(resultFor(hb.probePool, fast), TCP, ProbeMetrics{Latency: 30 * ms, DownloadBytesPerSec: 5_000_000}, true, now)
	hb.recordMetrics(resultFor(hb.probePool, slow), TCP, ProbeMetrics{Latency: 10 * ms, DownloadBytesPerSec: 1_000_000}, true, now)
	hb.recordMetrics(resultFor(hb.probePool, fast), UDP, ProbeMetrics{Latency: 25 * ms}, true, now)
	hb.recordMetrics(resultFor(hb.probePool, slow), UDP, ProbeMetrics{Latency: 5 * ms}, true, now)

	// UDP selection enforces min_bandwidth from TCP speedtest and filters out slow.
	requireOrder(t, stage.Select(Request{Protocol: UDP, ReadOnly: true}), "fast")
}

func TestSpeedtestTwoPhaseProbeBandwidthIntervalAndLogs(t *testing.T) {
	handler := &captureHandler{}
	prev := slog.Default()
	slog.SetDefault(slog.New(handler))
	t.Cleanup(func() { slog.SetDefault(prev) })

	srv := startLocalSpeedtestServer(t, "probe-secret")

	opts := DefaultProbeOptions()
	opts.Type = ProbeTypeSpeedtest
	opts.Interval = time.Hour
	opts.Timeout = 10 * time.Second
	opts.UDPDNS = ""
	opts.Concurrency = 4
	opts.Speedtest = SpeedtestProbeOptions{
		Server:               srv.Addr().String(),
		Token:                "probe-secret",
		PingCount:            3,
		DownloadBytes:        speedtest.ByteSize(256 << 10),
		DownloadDuration:     2 * time.Second,
		WarmupDuration:       50 * time.Millisecond,
		BandwidthConcurrency: 1,
		BandwidthInterval:    time.Hour,
	}

	stage, err := NewHighestBandwidth(HighestBandwidthOptions{Probe: opts})
	if err != nil {
		t.Fatal(err)
	}
	pool := stage.(*highestBandwidth).probePool
	pool.SetOutputKey("speed_auto")

	fastDialer := &speedtestDialer{readBPS: 1_200_000} // ~9.6 Mbps
	slowDialer := &speedtestDialer{readBPS: 300_000}   // ~2.4 Mbps
	deadDialer := &speedtestDialer{}
	deadDialer.fail.Store(true)

	fastNode := testNode("fast", 1)
	fastNode.Dialer = fastDialer
	slowNode := testNode("slow", 2)
	slowNode.Dialer = slowDialer
	deadNode := testNode("dead", 3)
	deadNode.Dialer = deadDialer

	stage.UpdateNodes([]outbound.Node{slowNode, deadNode, fastNode})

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

	waitUntil(t, "speedtest initial round settled", func() bool {
		return pool.ProbeSettled()
	})

	// Dead node excluded; fast node ranked above slow node.
	requireOrder(t, stage.Select(Request{Protocol: TCP, ReadOnly: true}), "fast", "slow")

	// Multi-node first round does 1 RTT dial + 1 BW dial per healthy node = 2 dials each.
	if got := fastDialer.dials.Load(); got != 2 {
		t.Fatalf("fastDialer dials after round 1 = %d, want 2 (Phase A + Phase B)", got)
	}
	if got := slowDialer.dials.Load(); got != 2 {
		t.Fatalf("slowDialer dials after round 1 = %d, want 2 (Phase A + Phase B)", got)
	}
	if got := deadDialer.dials.Load(); got != 1 {
		t.Fatalf("deadDialer dials after round 1 = %d, want 1 (failed in Phase A)", got)
	}

	// Second round within bandwidth_interval reuses bandwidth and runs Phase A RTT only (+1 dial per healthy node).
	stage.QueueProbe()
	waitUntil(t, "second speedtest round settled", func() bool {
		pool.mu.RLock()
		rounds := pool.rounds
		pool.mu.RUnlock()
		return rounds >= 2 && pool.ProbeSettled()
	})
	if got := fastDialer.dials.Load(); got != 3 {
		t.Fatalf("fastDialer dials after cached BW round = %d, want 3 (only Phase A RTT)", got)
	}
	requireOrder(t, stage.Select(Request{Protocol: TCP, ReadOnly: true}), "fast", "slow")

	// Verify INFO summary log includes probe_type=speedtest and best_download.
	handler.mu.Lock()
	var sawSummary bool
	for _, r := range handler.records {
		if r.msg == "output probe completed" && r.attrs["output_key"] == "speed_auto" {
			if r.attrs["probe_type"] == ProbeTypeSpeedtest && r.attrs["best_download_node"] == "fast" {
				sawSummary = true
			}
		}
	}
	handler.mu.Unlock()
	if !sawSummary {
		t.Fatal("expected INFO summary log with probe_type=speedtest and best_download_node=fast")
	}
}

func TestSpeedtestSingleNodeUsesSingleConnection(t *testing.T) {
	srv := startLocalSpeedtestServer(t, "single-secret")

	opts := DefaultProbeOptions()
	opts.Type = ProbeTypeSpeedtest
	opts.Interval = time.Hour
	opts.Timeout = 10 * time.Second
	opts.UDPDNS = ""
	opts.Speedtest = SpeedtestProbeOptions{
		Server:               srv.Addr().String(),
		Token:                "single-secret",
		PingCount:            3,
		DownloadBytes:        speedtest.ByteSize(128 << 10),
		DownloadDuration:     time.Second,
		UploadBytes:          speedtest.ByteSize(128 << 10),
		UploadDuration:       time.Second,
		WarmupDuration:       20 * time.Millisecond,
		BandwidthConcurrency: 1,
	}

	stage, err := NewHighestBandwidth(HighestBandwidthOptions{Probe: opts})
	if err != nil {
		t.Fatal(err)
	}
	pool := stage.(*highestBandwidth).probePool
	dialer := &speedtestDialer{}
	node := testNode("solo", 1)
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

	waitUntil(t, "solo speedtest settled", func() bool {
		return pool.ProbeSettled()
	})
	if got := dialer.dials.Load(); got != 1 {
		t.Fatalf("single-node speedtest dials = %d, want 1", got)
	}
	pool.mu.RLock()
	h := pool.members[node.Key()].health[TCP]
	pool.mu.RUnlock()
	if !h.healthy || h.metrics.DownloadBytesPerSec == 0 || h.metrics.UploadBytesPerSec == 0 {
		t.Fatalf("unexpected solo health metrics: %+v", h)
	}
}
