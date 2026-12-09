package service_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/config"
)

func TestDirectAndBlackholeOutputs(t *testing.T) {
	var blockedConnections atomic.Int32
	blockedTCP := listenTCP(t)
	accept(t, blockedTCP, func(net.Conn) { blockedConnections.Add(1) })
	blockedUDP := startUDP(t, false, true)
	goodTCP := listenTCP(t)
	accept(t, goodTCP, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	goodUDP := startUDP(t, false, true)

	cfg := parseConfig(t, fmt.Sprintf(`
outputs:
  - {key: local, type: direct}
  - {key: drop, type: blackhole}
  - {key: allowed, type: virtual, options: {output_key: [local]}}
input_groups:
  - inputs:
      - {type: socks5, options: {listen: '127.0.0.1:0', username: tester, password: secret}}
      - {type: http, options: {listen: '127.0.0.1:0'}}
    routers:
      - type: and
        options:
          conditions:
            - {type: protocol, options: {protocols: [tcp]}}
            - {type: port, options: {ports: '%d'}}
        output_key: drop
      - type: and
        options:
          conditions:
            - {type: protocol, options: {protocols: [udp]}}
            - {type: port, options: {ports: '%d'}}
        output_key: drop
      - {type: all, output_key: allowed}
`, blockedTCP.Addr().(*net.TCPAddr).Port, blockedUDP.addr.Port))
	addresses, _ := runSelector(t, cfg)
	socks, http := addresses[0].String(), addresses[1].String()
	target := M.SocksaddrFromNet(blockedTCP.Addr()).Unwrap()
	assertClosedWithoutReply(t, socksConnectRequest(t, socks, target))
	for _, request := range []string{
		fmt.Sprintf("GET http://%s/ HTTP/1.1\r\nHost: %s\r\n\r\n", target, target),
		fmt.Sprintf("CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", target, target),
	} {
		conn, err := net.DialTimeout("tcp", http, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		write(t, conn, []byte(request))
		assertClosedWithoutReply(t, conn)
	}

	_, socket, _ := associate(t, socks)
	_ = socket.SetReadDeadline(time.Now().Add(80 * time.Millisecond))
	writeUDP(t, socket, blockedUDP.addr, "blocked UDP")
	var packet [1024]byte
	_, err := socket.Read(packet[:])
	var timeout net.Error
	if !errors.As(err, &timeout) || !timeout.Timeout() {
		t.Fatalf("expected blackhole UDP to time out, got %v", err)
	}
	exchangeUDP(t, socket, goodUDP.addr, "direct datagram after drop")
	goodTarget := M.ParseSocksaddrHostPort("localhost", uint16(goodTCP.Addr().(*net.TCPAddr).Port))
	exchangeTCP(t, connectThrough(t, socks, goodTarget), "direct stream")
	if blockedConnections.Load() != 0 || blockedUDP.count.Load() != 0 {
		t.Fatal("blackhole traffic reached its destination")
	}
}

func TestBlackholeOnlyStarts(t *testing.T) {
	cfg := parseConfig(t, "outputs: [{type: blackhole, options: {}}]\n"+legacyInput)
	addresses, _ := runSelector(t, cfg)
	assertClosedWithoutReply(t, socksConnectRequest(t, addresses[0].String(), M.ParseSocksaddr("blocked.test:80")))
}

func parseConfig(t *testing.T, body string) config.Config {
	t.Helper()
	dir, err := os.MkdirTemp("", "ps-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	cfg, err := config.Parse(fmt.Appendf(nil, "data: %q\n%s", dir, body))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func socksConnectRequest(t *testing.T, address string, target M.Socksaddr) net.Conn {
	t.Helper()
	conn, status := negotiate(t, address, "secret")
	if status != 0 {
		t.Fatalf("valid password returned %d", status)
	}
	var request bytes.Buffer
	request.Write([]byte{5, 1, 0})
	if err := M.SocksaddrSerializer.WriteAddrPort(&request, target); err != nil {
		t.Fatal(err)
	}
	write(t, conn, request.Bytes())
	return conn
}

func assertClosedWithoutReply(t *testing.T, conn net.Conn) {
	t.Helper()
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	var reply [1]byte
	n, err := conn.Read(reply[:])
	var timeout net.Error
	if n != 0 || err == nil || (errors.As(err, &timeout) && timeout.Timeout()) {
		t.Fatalf("read = %d bytes, %v, want immediate closure without a reply", n, err)
	}
}
