package service_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/outbound"
	"proxy-selector/internal/routing"
	"proxy-selector/internal/strategy"
)

type fixedTCPDialer struct {
	outbound.Dialer
	address string
}

func (d fixedTCPDialer) DialTCP(ctx context.Context, _ M.Socksaddr) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, "tcp", d.address)
}

func dialLocalTCP(t *testing.T, address string) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", address, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestTCPForwardThroughProxyAndDetour(t *testing.T) {
	echo := listenTCP(t)
	accept(t, echo, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	echoPort := uint16(echo.Addr().(*net.TCPAddr).Port)
	echoIPTarget := M.SocksaddrFromNet(echo.Addr()).Unwrap()
	domainTarget := fmt.Sprintf("service.internal.test:%d", echoPort)

	relay, relayRequests := recordingRelay(t, directFixtureRoute)
	exit, exitRequests := recordingRelay(t, func(routing.Request) (strategy.Selection, error) {
		return strategy.Selection{Candidates: []strategy.Candidate{{
			Node: outbound.Node{Dialer: fixedTCPDialer{address: echo.Addr().String()}},
		}}}, nil
	})

	cfg := parseConfig(t, fmt.Sprintf(`
outputs:
  - {key: relay, type: socks5, options: {server: %q}}
  - {key: exit, type: socks5, detour: relay, options: {server: %q}}
input_groups:
  - inputs:
      - type: tcp_forward
        options:
          listen: "127.0.0.1:0"
          target: %q
    routers:
      - {type: all, output_key: exit}
  - inputs:
      - type: tcp_forward
        options:
          listen: "127.0.0.1:0"
          target: %q
    routers:
      - {type: all, output_key: relay}
`, relay, exit, domainTarget, echo.Addr().String()))

	addresses, _ := runSelector(t, cfg)
	exchangeTCP(t, dialLocalTCP(t, addresses[0].String()), "multi-hop domain tcp forward")
	requireRelayRequest(t, relayRequests, strategy.TCP, M.ParseSocksaddr(exit))
	requireRelayRequest(t, exitRequests, strategy.TCP, M.Socksaddr{Fqdn: "service.internal.test", Port: echoPort})

	exchangeTCP(t, dialLocalTCP(t, addresses[1].String()), "single-hop ip tcp forward")
	requireRelayRequest(t, relayRequests, strategy.TCP, echoIPTarget)
}

func TestTCPForwardRoutesMultiplePortsAndBlackhole(t *testing.T) {
	directEcho := listenTCP(t)
	accept(t, directEcho, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	proxyEcho := listenTCP(t)
	accept(t, proxyEcho, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	var blockedConnections atomic.Int32
	blockedTCP := listenTCP(t)
	accept(t, blockedTCP, func(net.Conn) { blockedConnections.Add(1) })

	proxy, proxyRequests := recordingRelay(t, directFixtureRoute)
	cfg := parseConfig(t, fmt.Sprintf(`
outputs:
  - {key: local, type: direct}
  - {key: proxy, type: socks5, options: {server: %q}}
  - {key: drop, type: blackhole}
input_groups:
  - inputs:
      - {type: tcp_forward, options: {listen: "127.0.0.1:0", target: %q}}
      - {type: tcp_forward, options: {listen: "127.0.0.1:0", target: %q}}
      - {type: tcp_forward, options: {listen: "127.0.0.1:0", target: %q}}
    routers:
      - {type: port, options: {ports: '%d'}, output_key: drop}
      - {type: port, options: {ports: '%d'}, output_key: proxy}
      - {type: all, output_key: local}
`, proxy, directEcho.Addr().String(), proxyEcho.Addr().String(), blockedTCP.Addr().String(),
		blockedTCP.Addr().(*net.TCPAddr).Port, proxyEcho.Addr().(*net.TCPAddr).Port))

	addresses, _ := runSelector(t, cfg)
	exchangeTCP(t, dialLocalTCP(t, addresses[0].String()), "routed to direct")
	exchangeTCP(t, dialLocalTCP(t, addresses[1].String()), "routed to proxy")
	requireRelayRequest(t, proxyRequests, strategy.TCP, M.SocksaddrFromNet(proxyEcho.Addr()).Unwrap())

	assertClosedWithoutReply(t, dialLocalTCP(t, addresses[2].String()))
	if blockedConnections.Load() != 0 {
		t.Fatalf("blockedConnections = %d, want 0", blockedConnections.Load())
	}
}

func TestTCPForwardLegacyInputsAndShutdown(t *testing.T) {
	echo := listenTCP(t)
	accept(t, echo, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })

	cfg := parseConfig(t, fmt.Sprintf(`
outputs:
  - type: direct
inputs:
  - type: tcp_forward
    options:
      listen: "127.0.0.1:0"
      target: %q
`, echo.Addr().String()))

	addresses, stop := runSelector(t, cfg)
	listenAddr := addresses[0].String()
	tunnel := dialLocalTCP(t, listenAddr)
	exchangeTCP(t, tunnel, "legacy tcp forward")

	stop()
	assertTunnelClosed(t, tunnel)
	if conn, err := net.DialTimeout("tcp", listenAddr, time.Second); err == nil {
		_ = conn.Close()
		t.Fatalf("tcp_forward input %s still accepts connections after shutdown", listenAddr)
	}
}
