package service_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/config"
	"proxy-selector/internal/outbound"
	"proxy-selector/internal/routing"
	"proxy-selector/internal/service"
	"proxy-selector/internal/speedtest"
	"proxy-selector/internal/strategy"
	"proxy-selector/internal/subscription"
)

type rateLimitedConn struct {
	net.Conn
	bps  float64
	mu   sync.Mutex
	next time.Time
}

func (c *rateLimitedConn) pace(n int) {
	if c.bps <= 0 || n <= 0 {
		return
	}
	c.mu.Lock()
	now := time.Now()
	if c.next.IsZero() || c.next.Before(now) {
		c.next = now
	}
	c.next = c.next.Add(time.Duration(float64(n) / c.bps * float64(time.Second)))
	wait := time.Until(c.next)
	c.mu.Unlock()
	if wait > 0 {
		time.Sleep(wait)
	}
}

func (c *rateLimitedConn) Read(p []byte) (int, error) {
	if c.bps > 0 && len(p) > 8192 {
		p = p[:8192]
	}
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.pace(n)
	}
	return n, err
}

type rateLimitedDialer struct {
	bps float64
}

func (d rateLimitedDialer) DialTCP(ctx context.Context, dst M.Socksaddr) (net.Conn, error) {
	raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", dst.String())
	if err != nil {
		return nil, err
	}
	return &rateLimitedConn{Conn: raw, bps: d.bps}, nil
}

func (d rateLimitedDialer) DialUDP(ctx context.Context, dst M.Socksaddr) (net.PacketConn, error) {
	return outbound.NewDirect().Dialer.DialUDP(ctx, dst)
}

func throttledRelayRoute(bps float64) func(routing.Request) (strategy.Selection, error) {
	node := outbound.Node{
		Config: subscription.Node{Type: "direct", Name: "throttled"},
		Dialer: rateLimitedDialer{bps: bps},
	}
	return func(routing.Request) (strategy.Selection, error) {
		return strategy.Selection{Candidates: []strategy.Candidate{{Node: node}}}, nil
	}
}

func TestSpeedtestHighestBandwidthAndUDPIntegration(t *testing.T) {
	srvCfg := speedtest.DefaultServerConfig()
	srvCfg.Listen = "127.0.0.1:0"
	srvCfg.Token = "integration-secret"
	srv, err := speedtest.Listen(t.Context(), srvCfg)
	if err != nil {
		t.Fatal(err)
	}
	srvCtx, srvCancel := context.WithCancel(t.Context())
	srvDone := make(chan error, 1)
	go func() { srvDone <- srv.Serve(srvCtx) }()
	t.Cleanup(func() {
		srvCancel()
		<-srvDone
	})

	slowRelay, slowRequests := recordingRelay(t, throttledRelayRoute(250_000))  // ~2 Mbps (below min_bandwidth 4Mbps)
	fastRelay, fastRequests := recordingRelay(t, throttledRelayRoute(1_500_000)) // ~12 Mbps (passes min_bandwidth)
	dns := startUDP(t, true, true)
	udpEcho := startUDP(t, false, true)

	cfg := parseConfig(t, fmt.Sprintf(`
outputs:
  - {key: slow, type: socks5, options: {name: slow, server: %q}}
  - {key: fast, type: socks5, options: {name: fast, server: %q}}
  - key: auto
    type: virtual
    options: {output_key: [slow, fast]}
    selection:
      strategy: highest_bandwidth
      options:
        max_latency: 500ms
        min_bandwidth: "4Mbps"
        tolerance: "1Mbps"
        probe:
          type: speedtest
          interval: 1h
          timeout: 10s
          udp_dns: %q
          concurrency: 2
          options:
            server: %q
            token: "integration-secret"
            ping_count: 3
            download_bytes: "256KiB"
            download_duration: 2s
            warmup_duration: 50ms
            bandwidth_concurrency: 1
input_groups:
  - inputs: [{type: socks5, options: {listen: '127.0.0.1:0', username: tester, password: secret}}]
    routers: [{type: all, output_key: auto}]
`, slowRelay, fastRelay, dns.addr.String(), srv.Addr().String()))

	addresses, _ := runSelector(t, cfg)
	autoStage := cfg.Outputs[2].Selection.Stage
	monitor := autoStage.(interface{ ProbeSettled() bool })

	waitFor(t, "initial speedtest probe round settled", func() bool {
		sel := autoStage.Select(strategy.Request{Protocol: strategy.TCP, ReadOnly: true})
		return len(sel.Candidates) > 0 && monitor.ProbeSettled()
	})

	tcpSel := autoStage.Select(strategy.Request{Protocol: strategy.TCP, ReadOnly: true})
	if len(tcpSel.Candidates) != 1 || tcpSel.Candidates[0].Node.Config.Name != "fast" {
		t.Fatalf("TCP candidates = %+v, want only fast", tcpSel.Candidates)
	}
	udpSel := autoStage.Select(strategy.Request{Protocol: strategy.UDP, ReadOnly: true})
	if len(udpSel.Candidates) != 1 || udpSel.Candidates[0].Node.Config.Name != "fast" {
		t.Fatalf("UDP candidates = %+v, want only fast", udpSel.Candidates)
	}

	// Drain probe traffic before verifying application forwarding.
	for len(slowRequests) > 0 {
		<-slowRequests
	}
	for len(fastRequests) > 0 {
		<-fastRequests
	}

	echo := listenTCP(t)
	accept(t, echo, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	target := M.SocksaddrFromNet(echo.Addr()).Unwrap()
	socks := addresses[0].String()

	exchangeTCP(t, connectThrough(t, socks, target), "via fast speedtest node")
	requireRelayRequest(t, fastRequests, strategy.TCP, target)

	_, udpSock, _ := associate(t, socks)
	exchangeUDP(t, udpSock, udpEcho.addr, "udp via fast speedtest node")
	requireRelayRequest(t, fastRequests, strategy.UDP, udpEcho.addr)

	if len(slowRequests) != 0 {
		t.Fatal("slow relay was unexpectedly used despite failing min_bandwidth")
	}
}

func TestStandaloneProbeServerService(t *testing.T) {
	cfg, err := config.Parse([]byte(`
probe_server:
  listen: "127.0.0.1:0"
  token: "standalone-secret"
  max_download_bytes: "1MiB"
  max_download_duration: 2s
`))
	if err != nil {
		t.Fatalf("config.Parse error = %v", err)
	}
	svc, err := service.Listen(t.Context(), cfg)
	if err != nil {
		t.Fatalf("service.Listen error = %v", err)
	}
	if len(svc.Addrs()) != 0 {
		t.Fatalf("Addrs() = %v, want empty in standalone probe_server mode", svc.Addrs())
	}
	addr := svc.ProbeServerAddr()
	if addr == nil {
		t.Fatal("ProbeServerAddr() = nil, want bound listener address")
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- svc.Serve(ctx) }()
	var stopped sync.Once
	stop := func() {
		stopped.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("Serve() error = %v", err)
				}
			case <-time.After(3 * time.Second):
				t.Error("standalone probe_server service did not exit after cancellation")
			}
		})
	}
	t.Cleanup(stop)

	dial := func(dialCtx context.Context, target string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(dialCtx, "tcp", target)
	}
	res, err := speedtest.Probe(t.Context(), dial, speedtest.ClientConfig{
		Server:           addr.String(),
		Token:            "standalone-secret",
		PingCount:        3,
		DownloadBytes:    speedtest.ByteSize(256 << 10),
		DownloadDuration: 2 * time.Second,
		WarmupDuration:   20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("speedtest.Probe error = %v", err)
	}
	if res.RTT.Samples != 3 || res.DownloadBytes == 0 || res.DownloadBytesPerSec <= 0 {
		t.Fatalf("unexpected probe result: %+v", res)
	}

	if _, err := speedtest.ProbeRTT(t.Context(), dial, speedtest.ClientConfig{
		Server:    addr.String(),
		Token:     "wrong-secret",
		PingCount: 1,
	}); err == nil {
		t.Fatal("expected authentication error with wrong token")
	}

	stop()
	if conn, err := net.DialTimeout("tcp", addr.String(), time.Second); err == nil {
		_ = conn.Close()
		t.Fatalf("probe_server %s still accepts connections after shutdown", addr)
	}
}

func TestCombinedProxyAndProbeServerService(t *testing.T) {
	cfg := parseConfig(t, `
probe_server:
  listen: "127.0.0.1:0"
  token: "combined-secret"
outputs:
  - {key: direct, type: direct}
input_groups:
  - inputs: [{type: socks5, options: {listen: "127.0.0.1:0", username: tester, password: secret}}]
    routers: [{type: all, output_key: direct}]
`)
	svc, err := service.Listen(t.Context(), cfg)
	if err != nil {
		t.Fatalf("service.Listen error = %v", err)
	}
	if len(svc.Addrs()) != 1 || svc.ProbeServerAddr() == nil {
		t.Fatalf("Addrs=%v ProbeServerAddr=%v", svc.Addrs(), svc.ProbeServerAddr())
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- svc.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Serve() error = %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Error("combined service did not exit after cancellation")
		}
	})

	echo := listenTCP(t)
	accept(t, echo, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	target := M.SocksaddrFromNet(echo.Addr()).Unwrap()
	exchangeTCP(t, connectThrough(t, svc.Addrs()[0].String(), target), "combined socks5")

	dial := func(dialCtx context.Context, dst string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(dialCtx, "tcp", dst)
	}
	res, err := speedtest.ProbeRTT(t.Context(), dial, speedtest.ClientConfig{
		Server:    svc.ProbeServerAddr().String(),
		Token:     "combined-secret",
		PingCount: 2,
	})
	if err != nil {
		t.Fatalf("speedtest.ProbeRTT error = %v", err)
	}
	if res.RTT.Samples != 2 {
		t.Fatalf("RTT.Samples = %d, want 2", res.RTT.Samples)
	}

	// Verify Listen closes already-bound proxy inputs if probe_server fails to bind.
	conflictCfg := parseConfig(t, fmt.Sprintf(`
probe_server:
  listen: %q
  token: "combined-secret"
outputs:
  - {key: direct, type: direct}
input_groups:
  - inputs: [{type: socks5, options: {listen: "127.0.0.1:0"}}]
    routers: [{type: all, output_key: direct}]
`, svc.ProbeServerAddr().String()))
	if _, err := service.Listen(t.Context(), conflictCfg); err == nil {
		t.Fatal("expected Listen error when probe_server address is already in use")
	}
}
