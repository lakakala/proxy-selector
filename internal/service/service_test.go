package service_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/config"
	"proxy-selector/internal/service"
	"proxy-selector/internal/strategy"
)

type feedResponse struct {
	code     int
	body     string
	requests atomic.Int64
}

const legacyInput = `socks5:
  listen: "127.0.0.1:0"
  username: tester
  password: secret
`

const mixedInputs = `inputs:
  - type: socks5
    options:
      listen: "127.0.0.1:0"
      username: tester
      password: secret
  - type: http
    options:
      listen: "127.0.0.1:0"
      username: tester
      password: http-secret
`

func TestSubscriptionRefreshPreservesExistingPaths(t *testing.T) {
	ss := startShadowsocks(t)
	vless := startVLESS(t)
	dns := startUDP(t, true, true)
	echoUDP := startUDP(t, false, true)
	echoTCP := listenTCP(t)
	accept(t, echoTCP, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	target := M.Socksaddr{Fqdn: "localhost", Port: uint16(echoTCP.Addr().(*net.TCPAddr).Port)}

	var feed atomic.Pointer[feedResponse]
	feed.Store(&feedResponse{code: http.StatusOK, body: ss.link + "\n"})
	subscription := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		response := feed.Load()
		response.requests.Add(1)
		w.WriteHeader(response.code)
		_, _ = io.WriteString(w, response.body)
	}))
	t.Cleanup(subscription.Close)

	addresses, active, stop := startSelector(t, subscription.URL, dns.addr, "80ms", mixedInputs)
	addr, httpAddr := addresses[0].String(), addresses[1].String()
	waitForRoute(t, active, strategy.TCP, "ss")
	waitForRoute(t, active, strategy.UDP, "ss")

	if _, code := negotiate(t, addr, "http-secret"); code != 1 {
		t.Fatalf("HTTP password authenticated on SOCKS5 with code %d", code)
	}
	origin := startHTTPOrigin(t)
	client := newHTTPClient(t, httpAddr, "http-secret", nil)
	rejectSOCKSCredentialsOnHTTP(t, httpAddr, origin.URL)
	exchangeHTTP(t, client, origin.URL, "before refresh")
	waitForTCPDestination(t, ss, M.ParseSocksaddr(strings.TrimPrefix(origin.URL, "http://")))

	tcp := connectThrough(t, addr, target)
	exchangeTCP(t, tcp, "before refresh")
	udpControl, udp, bound := associate(t, addr)
	exchangeUDP(t, udp, echoUDP.addr, "shadowsocks")
	rejectOtherUDPPeer(t, bound, echoUDP.addr)

	for _, response := range []*feedResponse{
		{code: http.StatusServiceUnavailable},
		{code: http.StatusOK, body: "\n# empty feed\n"},
	} {
		feed.Store(response)
		waitFor(t, "two failed refreshes", func() bool { return response.requests.Load() >= 2 })
		waitForRoute(t, active, strategy.TCP, "ss")
	}

	encoded := base64.StdEncoding.EncodeToString([]byte(vless.link + "\n"))
	feed.Store(&feedResponse{code: http.StatusOK, body: encoded})
	waitForRoute(t, active, strategy.TCP, "vless")
	waitForRoute(t, active, strategy.UDP, "vless")
	exchangeTCP(t, tcp, "old TCP still works")
	exchangeUDP(t, udp, echoUDP.addr, "old UDP still works")
	_ = udpControl.Close()

	exchangeTCP(t, connectThrough(t, addr, target), "vless TCP")
	waitForTCPDestination(t, vless, target)
	exchangeHTTP(t, client, origin.URL, "after refresh")
	waitForTCPDestination(t, vless, M.ParseSocksaddr(strings.TrimPrefix(origin.URL, "http://")))
	exchangeHTTPS(t, httpAddr)

	control, vlessUDP, _ := associate(t, addr)
	exchangeUDP(t, vlessUDP, echoUDP.addr, "vless XUDP")
	_ = control.Close()
	timeout := time.NewTimer(3 * time.Second)
	defer timeout.Stop()
waitForUDPClosure:
	for {
		select {
		case dst := <-vless.udpClosed:
			if dst == echoUDP.addr {
				break waitForUDPClosure
			}
		case <-timeout.C:
			t.Fatal("closing UDP ASSOCIATE control connection did not close the VLESS datagram path")
		}
	}

	tunnel := connectHTTPWithEarlyData(t, httpAddr, target, "buffered tunnel data")
	stop()
	assertTunnelClosed(t, tunnel)
	for _, address := range addresses {
		if conn, err := net.DialTimeout("tcp", address.String(), time.Second); err == nil {
			_ = conn.Close()
			t.Fatalf("input %s still accepts connections after shutdown", address)
		}
	}
}

func TestSubscriptionCacheSupportsOfflineRestart(t *testing.T) {
	relay, requests := recordingRelay(t, directFixtureRoute)
	var invalid atomic.Bool
	feed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if invalid.Load() {
			// This entry parses successfully, but its cipher cannot build an outbound.
			_, _ = io.WriteString(w, "ss://unknown-cipher:password@127.0.0.1:1")
			return
		}
		_, _ = io.WriteString(w, "socks5://"+relay+"#cached")
	}))
	t.Cleanup(feed.Close)
	cfg := parseConfig(t, fmt.Sprintf("outputs: [{type: url, options: {url: %q}}]\n", feed.URL)+legacyInput)
	echo := listenTCP(t)
	accept(t, echo, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	target := M.SocksaddrFromNet(echo.Addr()).Unwrap()

	checkForwarding := func() {
		t.Helper()
		addresses, stop := runSelector(t, cfg)
		exchangeTCP(t, connectThrough(t, addresses[0].String(), target), "cached subscription")
		requireRelayRequest(t, requests, strategy.TCP, target)
		stop()
	}
	checkForwarding()
	invalid.Store(true)
	checkForwarding()
	feed.Close()
	checkForwarding()
}

func TestProbeFailureAndRecoveryAreIndependent(t *testing.T) {
	ss := startShadowsocks(t)
	dns := startUDP(t, true, false)
	encoded := base64.StdEncoding.EncodeToString([]byte(ss.link))
	source := serveTestSubscription(t, encoded).URL
	_, active, _ := startSelector(t, source, dns.addr, "6h", legacyInput)
	waitForRoute(t, active, strategy.TCP, "ss")
	waitFor(t, "repeated UDP probe attempts", func() bool { return dns.count.Load() >= 2 })
	if activeName(active, strategy.UDP) != "" {
		t.Fatal("a node with failed DNS probes appeared in UDP candidates")
	}
	dns.enabled.Store(true)
	waitForRoute(t, active, strategy.UDP, "ss")
	dns.enabled.Store(false)
	waitForRoute(t, active, strategy.UDP, "")
	if activeName(active, strategy.TCP) != "ss" {
		t.Fatal("UDP failure removed a healthy TCP node")
	}
}

func serveTestSubscription(t *testing.T, body string) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(server.Close)
	return server
}

func startSelector(t *testing.T, source string, dns M.Socksaddr, refresh, inputs string) ([]net.Addr, strategy.Strategy, func()) {
	t.Helper()
	output := fmt.Sprintf("outputs:\n  - type: url\n    options: {url: %q, refresh: %s}\n", source, refresh)
	return startSelectorWithOutputs(t, output, dns, inputs)
}

func startSelectorWithOutputs(t *testing.T, outputs string, dns M.Socksaddr, inputs string) ([]net.Addr, strategy.Strategy, func()) {
	t.Helper()
	probe := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(probe.Close)
	text := fmt.Sprintf(`
%s
    selection:
      strategy: failover
      options:
        probe:
          type: http
          interval: 70ms
          timeout: 200ms
          udp_dns: %q
          options:
            url: %q
%s
`, outputs, dns.String(), probe.URL, inputs)
	cfg := parseConfig(t, text)
	addresses, stop := runSelector(t, cfg)
	return addresses, cfg.Outputs[0].Selection.Stage, stop
}

func runSelector(t *testing.T, cfg config.Config) ([]net.Addr, func()) {
	t.Helper()
	running, err := service.Listen(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- running.Serve(ctx) }()
	var stopped sync.Once
	stop := func() {
		stopped.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Error(err)
				}
			case <-time.After(3 * time.Second):
				t.Error("selector did not exit after cancellation")
			}
		})
	}
	t.Cleanup(stop)
	return running.Addrs(), stop
}

func TestInputBindFailureClosesPreviouslyBoundListener(t *testing.T) {
	occupied := listenTCP(t)
	available := listenTCP(t)
	first := available.Addr().String()
	if err := available.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := parseConfig(t, fmt.Sprintf(`
outputs: [{key: feed, type: url, options: {url: https://example.test/feed}}]
input_groups:
  - inputs: [{type: socks5, options: {listen: %q}}]
    routers: [{type: all, output_key: feed}]
  - inputs: [{type: http, options: {listen: %q}}]
    routers: [{type: all, output_key: feed}]
`, first, occupied.Addr().String()))
	if running, err := service.Listen(t.Context(), cfg); err == nil {
		running.Close()
		t.Fatal("listening succeeded with an occupied second input port")
	} else if !strings.Contains(err.Error(), "listen http on "+occupied.Addr().String()) {
		t.Fatalf("bind error did not identify the failed input: %v", err)
	}
	if listener, err := net.Listen("tcp", first); err != nil {
		t.Fatalf("first listener was not released: %v", err)
	} else {
		_ = listener.Close()
	}
}

func TestInputGroupsRouteTCPAndUDPThroughSelectedOutputs(t *testing.T) {
	ss, vless := startShadowsocks(t), startVLESS(t)
	dns := startUDP(t, true, true)
	udp := startUDP(t, false, true)
	tcp := listenTCP(t)
	accept(t, tcp, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	specific, shared, blocked := startHTTPOrigin(t), startHTTPOrigin(t), startHTTPOrigin(t)
	destination := func(origin *httptest.Server) M.Socksaddr {
		return M.ParseSocksaddr(strings.TrimPrefix(origin.URL, "http://"))
	}
	probe := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(probe.Close)
	ssFeed := serveTestSubscription(t, ss.link)
	vlessFeed := serveTestSubscription(t, vless.link)
	emptyFeed := serveTestSubscription(t, "")
	cfg := parseConfig(t, fmt.Sprintf(`
outputs:
  - key: ss
    type: url
    options: {url: %q}
    selection:
      strategy: failover
      options: {probe: &probe {type: http, interval: 1h, timeout: 1s, udp_dns: %q, options: {url: %q}}}
  - {key: vless, type: url, options: {url: %q}}
  - {key: empty, type: url, options: {url: %q}}
  - key: combined
    type: virtual
    options: {output_key: [ss, vless]}
    selection: {strategy: round_robin, options: {probe: *probe}}
input_groups:
  - inputs:
      - {type: socks5, options: {listen: '127.0.0.1:0', username: tester, password: secret}}
      - {type: http, options: &http {listen: '127.0.0.1:0', username: tester, password: http-secret}}
    routers:
      - type: and
        options:
          conditions:
            - {type: protocol, options: {protocols: [udp]}}
            - {type: port, options: {ports: '%d'}}
        output_key: vless
      - {type: domain, options: {domains: [localhost]}, output_key: ss}
      - {type: port, options: {ports: '%d'}, output_key: vless}
      - {type: port, options: {ports: '%d'}, output_key: empty}
      - {type: all, output_key: combined}
  - inputs: [{type: http, options: *http}]
    routers: [{type: port, options: {ports: '%d'}, output_key: combined}]
`, ssFeed.URL, dns.addr.String(), probe.URL, vlessFeed.URL, emptyFeed.URL,
		udp.addr.Port, destination(specific).Port, destination(blocked).Port, destination(shared).Port))
	addresses, _ := runSelector(t, cfg)
	waitForRoute(t, cfg.Outputs[0].Selection.Stage, strategy.TCP, "ss")
	rotation := cfg.Outputs[3].Selection.Stage
	waitFor(t, "virtual output to have two healthy nodes", func() bool {
		return len(rotation.Select(strategy.Request{Protocol: strategy.TCP}).Candidates) == 2
	})
	socksAddr := addresses[0].String()
	target := M.Socksaddr{Fqdn: "localhost", Port: uint16(tcp.Addr().(*net.TCPAddr).Port)}
	exchangeTCP(t, connectThrough(t, socksAddr, target), "domain rule")
	waitForTCPDestination(t, ss, target)
	control, socket, _ := associate(t, socksAddr)
	exchangeUDP(t, socket, udp.addr, "combined protocol and port rule")
	_ = control.Close()
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
waitForUDP:
	for {
		select {
		case target := <-vless.udpClosed:
			if target == udp.addr {
				break waitForUDP
			}
		case <-timer.C:
			t.Fatal("combined UDP rule did not use VLESS")
		}
	}

	firstClient := newHTTPClient(t, addresses[1].String(), "http-secret", nil)
	secondClient := newHTTPClient(t, addresses[2].String(), "http-secret", nil)
	exchangeHTTP(t, firstClient, specific.URL, "port rule")
	waitForTCPDestination(t, vless, destination(specific))
	exchangeHTTP(t, firstClient, shared.URL, "first group uses virtual output")
	exchangeHTTP(t, secondClient, shared.URL, "second group uses same virtual output")
	waitForTCPDestination(t, ss, destination(shared))
	waitForTCPDestination(t, vless, destination(shared))

	for _, client := range []*http.Client{firstClient, secondClient} {
		response, err := client.Get(blocked.URL)
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		if response.StatusCode != http.StatusBadGateway {
			t.Fatalf("expected failure for empty output or unmatched route, got %s", response.Status)
		}
	}
}

func TestMultipleHTTPInputsBindIndependently(t *testing.T) {
	cfg := parseConfig(t, `
subscription: {url: https://example.test/feed}
inputs:
  - type: http
    options: {listen: "127.0.0.1:0"}
  - type: http
    options: {listen: "127.0.0.1:0"}
`)
	running, err := service.Listen(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer running.Close()
	addresses := running.Addrs()
	if len(addresses) != 2 || addresses[0].String() == addresses[1].String() {
		t.Fatalf("expected two distinct listeners, got %v", addresses)
	}
}

func waitForRoute(t *testing.T, active strategy.Strategy, protocol strategy.Protocol, want string) {
	t.Helper()
	waitFor(t, fmt.Sprintf("%s route %q", protocol, want), func() bool { return activeName(active, protocol) == want })
}

func activeName(active strategy.Strategy, protocol strategy.Protocol) string {
	candidates := active.Select(strategy.Request{Protocol: protocol}).Candidates
	if len(candidates) == 0 {
		return ""
	}
	return candidates[0].Node.Config.Name
}

func waitFor(t *testing.T, condition string, ok func() bool) {
	t.Helper()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	timer := time.NewTimer(4 * time.Second)
	defer timer.Stop()
	for !ok() {
		select {
		case <-ticker.C:
		case <-timer.C:
			t.Fatalf("timed out waiting for %s", condition)
		}
	}
}

func negotiate(t *testing.T, addr, password string) (net.Conn, byte) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	write(t, conn, []byte{5, 2, 0, 2})
	var reply [2]byte
	if _, err := io.ReadFull(conn, reply[:]); err != nil || reply != [2]byte{5, 2} {
		t.Fatalf("method negotiation = %x, %v", reply, err)
	}
	auth := append([]byte{1, 6}, "tester"...)
	auth = append(auth, byte(len(password)))
	auth = append(auth, password...)
	write(t, conn, auth)
	if _, err := io.ReadFull(conn, reply[:]); err != nil || reply[0] != 1 {
		t.Fatalf("auth reply = %x, %v", reply, err)
	}
	return conn, reply[1]
}

func command(t *testing.T, addr string, cmd byte, target M.Socksaddr) (net.Conn, M.Socksaddr) {
	t.Helper()
	conn, status := negotiate(t, addr, "secret")
	if status != 0 {
		t.Fatalf("valid password returned %d", status)
	}
	var request bytes.Buffer
	request.Write([]byte{5, cmd, 0})
	if err := M.SocksaddrSerializer.WriteAddrPort(&request, target); err != nil {
		t.Fatal(err)
	}
	write(t, conn, request.Bytes())
	var reply [3]byte
	if _, err := io.ReadFull(conn, reply[:]); err != nil || reply != [3]byte{5, 0, 0} {
		t.Fatalf("SOCKS5 command %d reply = %x, %v", cmd, reply, err)
	}
	bound, err := M.SocksaddrSerializer.ReadAddrPort(conn)
	if err != nil {
		t.Fatal(err)
	}
	return conn, bound
}

func connectThrough(t *testing.T, addr string, target M.Socksaddr) net.Conn {
	t.Helper()
	conn, _ := command(t, addr, 1, target)
	return conn
}

func associate(t *testing.T, addr string) (net.Conn, *net.UDPConn, M.Socksaddr) {
	t.Helper()
	control, bound := command(t, addr, 3, M.ParseSocksaddr("0.0.0.0:0"))
	socket := dialUDP(t, bound)
	return control, socket, bound
}

func dialUDP(t *testing.T, addr M.Socksaddr) *net.UDPConn {
	t.Helper()
	socket, err := net.DialUDP("udp4", nil, addr.UDPAddr())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = socket.Close() })
	return socket
}

func exchangeTCP(t *testing.T, conn net.Conn, data string) {
	t.Helper()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	write(t, conn, []byte(data))
	got := make([]byte, len(data))
	if _, err := io.ReadFull(conn, got); err != nil || string(got) != data {
		t.Fatalf("proxied TCP = %q, %v, want %q", got, err, data)
	}
}

func writeUDP(t *testing.T, socket *net.UDPConn, target M.Socksaddr, payload string) {
	t.Helper()
	var packet bytes.Buffer
	packet.Write([]byte{0, 0, 0})
	if err := M.SocksaddrSerializer.WriteAddrPort(&packet, target); err != nil {
		t.Fatal(err)
	}
	packet.WriteString(payload)
	write(t, socket, packet.Bytes())
}

func exchangeUDP(t *testing.T, socket *net.UDPConn, target M.Socksaddr, payload string) {
	t.Helper()
	_ = socket.SetDeadline(time.Now().Add(3 * time.Second))
	writeUDP(t, socket, target, payload)
	var packet [1024]byte
	n, err := socket.Read(packet[:])
	if err != nil {
		t.Fatal(err)
	}
	if n < 4 || !bytes.Equal(packet[:3], []byte{0, 0, 0}) {
		t.Fatalf("invalid SOCKS5 UDP response = %x", packet[:n])
	}
	body := bytes.NewReader(packet[3:n])
	from, err := M.SocksaddrSerializer.ReadAddrPort(body)
	if err != nil || from != target {
		t.Fatalf("UDP response source = %v, %v, want %v", from, err, target)
	}
	got, err := io.ReadAll(body)
	if err != nil || string(got) != payload {
		t.Fatalf("UDP response payload = %q, %v, want %q", got, err, payload)
	}
}

func rejectOtherUDPPeer(t *testing.T, relay, target M.Socksaddr) {
	t.Helper()
	socket := dialUDP(t, relay)
	_ = socket.SetReadDeadline(time.Now().Add(80 * time.Millisecond))
	writeUDP(t, socket, target, "other client")
	var reply [1024]byte
	_, err := socket.Read(reply[:])
	var timeout net.Error
	if !errors.As(err, &timeout) || !timeout.Timeout() {
		t.Fatalf("packets from an unassociated sender should time out, got %v", err)
	}
}

func write(t *testing.T, w io.Writer, data []byte) {
	t.Helper()
	if n, err := w.Write(data); err != nil || n != len(data) {
		t.Fatalf("wrote %d of %d bytes: %v", n, len(data), err)
	}
}
