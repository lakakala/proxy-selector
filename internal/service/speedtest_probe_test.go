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

	"proxy-selector/internal/outbound"
	"proxy-selector/internal/routing"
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
