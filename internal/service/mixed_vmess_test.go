package service_test

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/strategy"
)

func TestMixedInputRoutesHTTPSOCKS5AndBlackhole(t *testing.T) {
	relay, relayRequests := recordingRelay(t, directFixtureRoute)
	origin := startHTTPOrigin(t)
	echo := listenTCP(t)
	accept(t, echo, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	echoTarget := M.SocksaddrFromNet(echo.Addr()).Unwrap()
	udp := startUDP(t, false, true)

	blocked := listenTCP(t)
	accept(t, blocked, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	blockedTarget := M.SocksaddrFromNet(blocked.Addr()).Unwrap()

	cfg := parseConfig(t, fmt.Sprintf(`
outputs:
  - {key: up, type: socks5, options: {server: %q}}
  - {key: drop, type: blackhole}
input_groups:
  - inputs:
      - type: mixed
        options: {listen: '127.0.0.1:0', username: tester, password: secret}
    routers:
      - {type: port, options: {ports: '%d'}, output_key: drop}
      - {type: all, output_key: up}
`, relay, blockedTarget.Port))

	addresses, _ := runSelector(t, cfg)
	mixedAddr := addresses[0].String()

	// HTTP forward request via mixed port.
	proxyURL, err := url.Parse("http://tester:secret@" + mixedAddr)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)}}
	t.Cleanup(client.CloseIdleConnections)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, origin.URL+"/via-mixed", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer origin-test")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("HTTP GET via mixed failed: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusCreated || !strings.Contains(string(body), "/via-mixed") {
		t.Fatalf("HTTP GET response = %d %q %v", resp.StatusCode, string(body), err)
	}
	originTarget := M.ParseSocksaddr(strings.TrimPrefix(origin.URL, "http://"))
	requireRelayRequest(t, relayRequests, strategy.TCP, originTarget)

	// SOCKS5 TCP CONNECT via the same mixed port.
	exchangeTCP(t, connectThrough(t, mixedAddr, echoTarget), "mixed-socks5-tcp")
	requireRelayRequest(t, relayRequests, strategy.TCP, echoTarget)

	// SOCKS5 UDP ASSOCIATE via the same mixed port.
	control, socket, _ := associate(t, mixedAddr)
	defer control.Close()
	exchangeUDP(t, socket, udp.addr, "mixed-socks5-udp")
	requireRelayRequest(t, relayRequests, strategy.UDP, udp.addr)

	// Blackhole port is dropped cleanly via SOCKS5 on mixed port.
	assertClosedWithoutReply(t, socksConnectRequest(t, mixedAddr, blockedTarget))
}

func TestVMessOutputChainsIntoVMessInput(t *testing.T) {
	const vmessUUID = "00000000-0000-4000-8000-000000000042"

	upstreamRelay, upstreamRequests := recordingRelay(t, directFixtureRoute)
	echo := listenTCP(t)
	accept(t, echo, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	echoTarget := M.SocksaddrFromNet(echo.Addr()).Unwrap()
	udp := startUDP(t, false, true)

	// Downstream proxy-selector exposing a raw TCP VMess input.
	downstreamCfg := parseConfig(t, fmt.Sprintf(`
outputs:
  - {key: up, type: socks5, options: {server: %q}}
input_groups:
  - inputs:
      - type: vmess
        options:
          listen: '127.0.0.1:0'
          uuid: %q
          alter_id: 0
    routers:
      - {type: all, output_key: up}
`, upstreamRelay, vmessUUID))
	downstreamAddrs, _ := runSelector(t, downstreamCfg)
	vmessAddr := downstreamAddrs[0].String()

	// Upstream proxy-selector exposing mixed input and forwarding out via VMess output into downstream VMess input.
	edgeCfg := parseConfig(t, fmt.Sprintf(`
outputs:
  - key: vmess_out
    type: vmess
    options:
      server: %q
      uuid: %q
      alter_id: 0
      security: auto
      transport: tcp
input_groups:
  - inputs:
      - type: mixed
        options: {listen: '127.0.0.1:0', username: tester, password: secret}
    routers:
      - {type: all, output_key: vmess_out}
`, vmessAddr, vmessUUID))
	edgeAddrs, _ := runSelector(t, edgeCfg)
	edgeAddr := edgeAddrs[0].String()

	// TCP: client -> edge(mixed) -> vmess output -> downstream(vmess input) -> upstreamRelay -> echo.
	exchangeTCP(t, connectThrough(t, edgeAddr, echoTarget), "chained-vmess-tcp")
	requireRelayRequest(t, upstreamRequests, strategy.TCP, echoTarget)

	// UDP: client -> edge(mixed SOCKS5 UDP) -> vmess output -> downstream(vmess input) -> upstreamRelay -> udp echo.
	control, socket, _ := associate(t, edgeAddr)
	defer control.Close()
	exchangeUDP(t, socket, udp.addr, "chained-vmess-udp")
	requireRelayRequest(t, upstreamRequests, strategy.UDP, udp.addr)
}
