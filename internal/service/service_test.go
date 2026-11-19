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
	"net/url"
	"os"
	"path/filepath"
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

func TestSOCKS5RefreshAndExistingPaths(t *testing.T) {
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

	addr, active := startSelector(t, subscription.URL, dns.addr, "80ms")
	waitForRoute(t, active, strategy.TCP, "ss")
	waitForRoute(t, active, strategy.UDP, "ss")

	if _, code := negotiate(t, addr, "incorrect"); code != 1 {
		t.Fatalf("bad password returned %d, want 1", code)
	}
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
	control, vlessUDP, _ := associate(t, addr)
	exchangeUDP(t, vlessUDP, echoUDP.addr, "vless XUDP")
	_ = control.Close()
	timeout := time.NewTimer(3 * time.Second)
	defer timeout.Stop()
	for {
		select {
		case dst := <-vless.udpClosed:
			if dst == echoUDP.addr {
				return
			}
		case <-timeout.C:
			t.Fatal("closing UDP ASSOCIATE control connection did not close the VLESS datagram path")
		}
	}
}

func TestProbeFailureAndRecoveryAreIndependent(t *testing.T) {
	ss := startShadowsocks(t)
	dns := startUDP(t, true, false)
	path := filepath.Join(t.TempDir(), "nodes.txt")
	encoded := base64.StdEncoding.EncodeToString([]byte(ss.link))
	if err := os.WriteFile(path, []byte(encoded), 0600); err != nil {
		t.Fatal(err)
	}
	source := (&url.URL{Scheme: "file", Path: path}).String()
	_, active := startSelector(t, source, dns.addr, "6h")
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

func startSelector(t *testing.T, source string, dns M.Socksaddr, refresh string) (string, strategy.Strategy) {
	t.Helper()
	probe := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(probe.Close)
	text := fmt.Sprintf(`
subscription:
  url: %q
  refresh: %s
socks5:
  username: tester
  password: secret
selection:
  strategy: failover
  options:
    probe:
      interval: 70ms
      timeout: 200ms
      tcp_url: %q
      udp_dns: %q
`, source, refresh, probe.URL, dns.String())
	cfg, err := config.Parse([]byte(text))
	if err != nil {
		t.Fatal(err)
	}
	listener := listenTCP(t)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- service.Serve(ctx, listener, cfg) }()
	t.Cleanup(func() {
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
	return listener.Addr().String(), cfg.Strategy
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
