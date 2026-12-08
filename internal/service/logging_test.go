package service_test

import (
	"bufio"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/outbound"
	"proxy-selector/internal/routing"
	"proxy-selector/internal/strategy"
)

type logEvent struct {
	Level slog.Level
	Msg   string
	Attrs map[string]any
}

type logRecorder struct {
	level  slog.Level
	mu     sync.Mutex
	events []logEvent
}

func (r *logRecorder) Enabled(_ context.Context, level slog.Level) bool {
	return level >= r.level
}

func (r *logRecorder) Handle(_ context.Context, rec slog.Record) error {
	attrs := make(map[string]any, rec.NumAttrs())
	rec.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		return true
	})
	r.mu.Lock()
	r.events = append(r.events, logEvent{Level: rec.Level, Msg: rec.Message, Attrs: attrs})
	r.mu.Unlock()
	return nil
}

func (r *logRecorder) WithAttrs([]slog.Attr) slog.Handler { return r }
func (r *logRecorder) WithGroup(string) slog.Handler      { return r }

func (r *logRecorder) waitEvent(t *testing.T, desc string, pred func(logEvent) bool) logEvent {
	t.Helper()
	var matched logEvent
	waitFor(t, desc, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		for _, ev := range r.events {
			if pred(ev) {
				matched = ev
				return true
			}
		}
		return false
	})
	return matched
}

func (r *logRecorder) snapshot() []logEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.events)
}

func captureLogs(t *testing.T, level slog.Level) *logRecorder {
	t.Helper()
	rec := &logRecorder{level: level}
	orig := slog.Default()
	slog.SetDefault(slog.New(rec))
	t.Cleanup(func() { slog.SetDefault(orig) })
	return rec
}

func TestEndToEndAccessLoggingAcrossInputs(t *testing.T) {
	rec := captureLogs(t, slog.LevelDebug)

	echo := listenTCP(t)
	accept(t, echo, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	echoPort := uint16(echo.Addr().(*net.TCPAddr).Port)
	echoIPTarget := M.SocksaddrFromNet(echo.Addr()).Unwrap()
	udp := startUDP(t, false, true)
	origin := startHTTPOrigin(t)

	// Closed listener to trigger deterministic dial failure.
	deadListener := listenTCP(t)
	deadAddr := deadListener.Addr().String()
	_ = deadListener.Close()

	// Relay + exit for multi-hop detour; exit redirects domain traffic to local echo.
	relayAddr, _ := recordingRelay(t, directFixtureRoute)
	exitAddr, _ := recordingRelay(t, func(routing.Request) (strategy.Selection, error) {
		return strategy.Selection{Candidates: []strategy.Candidate{{
			Node: outbound.Node{Dialer: fixedTCPDialer{address: echo.Addr().String()}},
		}}}, nil
	})

	cfg := parseConfig(t, fmt.Sprintf(`
outputs:
  - {key: direct, type: direct}
  - {key: relay, type: socks5, options: {name: Relay-HK, server: %q}}
  - {key: exit, type: socks5, detour: relay, options: {name: Exit-US, server: %q}}
  - {key: dead, type: socks5, options: {name: Dead-Node, server: %q}}
  - {key: drop, type: blackhole}
input_groups:
  - inputs:
      - type: mixed
        options: {listen: '127.0.0.1:0', username: tester, password: secret}
      - type: tcp_forward
        options: {listen: '127.0.0.1:0', target: 'fwd.example.test:%d'}
    routers:
      - {type: domain, options: {domains: ['blocked.example.test']}, output_key: drop}
      - {type: domain, options: {domains: ['broken.example.test']}, output_key: dead}
      - {type: domain_suffix, options: {domains: ['example.test']}, output_key: exit}
      - {type: cidr, options: {cidrs: ['127.0.0.0/8']}, output_key: direct}
      - {type: all, output_key: direct}
`, relayAddr, exitAddr, deadAddr, echoPort))

	addresses, _ := runSelector(t, cfg)
	mixedAddr := addresses[0].String()
	tcpFwdAddr := addresses[1].String()

	// 1. Mixed HTTP GET (authenticated) + close stats.
	proxyURL, err := url.Parse("http://tester:secret@" + mixedAddr)
	if err != nil {
		t.Fatal(err)
	}
	httpClient := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)}}
	t.Cleanup(httpClient.CloseIdleConnections)
	resp, err := httpClient.Get(origin.URL + "/access-log-test")
	if err != nil {
		t.Fatalf("HTTP GET failed: %v", err)
	}
	_, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	rec.waitEvent(t, "mixed HTTP GET connected log", func(ev logEvent) bool {
		return ev.Msg == "request connected" &&
			ev.Level == slog.LevelInfo &&
			ev.Attrs["input"] == "mixed" &&
			ev.Attrs["input_protocol"] == "http" &&
			ev.Attrs["http_method"] == "GET" &&
			ev.Attrs["input_group"] == int64(0) &&
			ev.Attrs["source_ip"] == "127.0.0.1" &&
			ev.Attrs["username"] == "tester" &&
			ev.Attrs["output_key"] == "direct" &&
			ev.Attrs["node"] == "direct"
	})

	// 1b. Mixed HTTP CONNECT domain tunnel through multi-hop detour.
	connectRaw := dialLocalTCP(t, mixedAddr)
	authHeader := base64.StdEncoding.EncodeToString([]byte("tester:secret"))
	if _, err := fmt.Fprintf(connectRaw, "CONNECT connect.example.test:%d HTTP/1.1\r\nHost: connect.example.test:%d\r\nProxy-Authorization: Basic %s\r\n\r\n", echoPort, echoPort, authHeader); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(connectRaw)
	statusLine, err := br.ReadString('\n')
	if err != nil || !strings.Contains(statusLine, "200") {
		t.Fatalf("CONNECT status = %q, %v", statusLine, err)
	}
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if line == "\r\n" {
			break
		}
	}
	_ = connectRaw.Close()
	rec.waitEvent(t, "mixed HTTP CONNECT domain connected log", func(ev logEvent) bool {
		return ev.Msg == "request connected" &&
			ev.Level == slog.LevelInfo &&
			ev.Attrs["input"] == "mixed" &&
			ev.Attrs["input_protocol"] == "http" &&
			ev.Attrs["http_method"] == "CONNECT" &&
			ev.Attrs["source_ip"] == "127.0.0.1" &&
			ev.Attrs["username"] == "tester" &&
			ev.Attrs["domain"] == "connect.example.test" &&
			ev.Attrs["detour_chain"] == "Relay-HK -> Exit-US"
	})

	// 2. Mixed HTTP authentication failure logs WARN.
	badProxyURL, _ := url.Parse("http://tester:wrong@" + mixedAddr)
	badHTTPClient := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(badProxyURL)}}
	t.Cleanup(badHTTPClient.CloseIdleConnections)
	badResp, err := badHTTPClient.Get(origin.URL + "/unauth")
	if err != nil {
		t.Fatalf("HTTP auth test request failed: %v", err)
	}
	_ = badResp.Body.Close()
	if badResp.StatusCode != http.StatusProxyAuthRequired {
		t.Fatalf("bad auth status = %d, want 407", badResp.StatusCode)
	}
	rec.waitEvent(t, "HTTP auth failure WARN log", func(ev logEvent) bool {
		return ev.Msg == "proxy authentication failed" &&
			ev.Level == slog.LevelWarn &&
			ev.Attrs["input"] == "mixed" &&
			ev.Attrs["input_protocol"] == "http" &&
			ev.Attrs["source_ip"] == "127.0.0.1"
	})

	// 3. Mixed SOCKS5 authentication failure logs WARN.
	if _, code := negotiate(t, mixedAddr, "wrong-password"); code != 1 {
		t.Fatalf("SOCKS5 bad auth code = %d, want 1", code)
	}
	rec.waitEvent(t, "SOCKS5 auth failure WARN log", func(ev logEvent) bool {
		return ev.Msg == "proxy authentication failed" &&
			ev.Level == slog.LevelWarn &&
			ev.Attrs["input"] == "mixed" &&
			ev.Attrs["input_protocol"] == "socks5" &&
			ev.Attrs["source_ip"] == "127.0.0.1"
	})

	// 4. Mixed SOCKS5 TCP domain through multi-hop detour + close stats.
	socksConn := connectThrough(t, mixedAddr, M.Socksaddr{Fqdn: "app.example.test", Port: echoPort})
	exchangeTCP(t, socksConn, "hello-detour")
	_ = socksConn.Close()

	rec.waitEvent(t, "mixed SOCKS5 multi-hop domain log", func(ev logEvent) bool {
		return ev.Msg == "request connected" &&
			ev.Level == slog.LevelInfo &&
			ev.Attrs["input"] == "mixed" &&
			ev.Attrs["input_protocol"] == "socks5" &&
			ev.Attrs["protocol"] == "tcp" &&
			ev.Attrs["source_ip"] == "127.0.0.1" &&
			ev.Attrs["username"] == "tester" &&
			ev.Attrs["domain"] == "app.example.test" &&
			ev.Attrs["rule"] == "routers[2]:domain_suffix" &&
			ev.Attrs["output_key"] == "exit" &&
			ev.Attrs["node"] == "Exit-US" &&
			ev.Attrs["detour_chain"] == "Relay-HK -> Exit-US"
	})
	rec.waitEvent(t, "mixed SOCKS5 DEBUG connection closed log", func(ev logEvent) bool {
		up, _ := ev.Attrs["upload_bytes"].(int64)
		down, _ := ev.Attrs["download_bytes"].(int64)
		return ev.Msg == "connection closed" &&
			ev.Level == slog.LevelDebug &&
			ev.Attrs["domain"] == "app.example.test" &&
			up >= int64(len("hello-detour")) &&
			down >= int64(len("hello-detour"))
	})

	// 5. Mixed SOCKS5 TCP domain triggering CIDR DNS resolution -> resolved_ip logged.
	localhostConn := connectThrough(t, mixedAddr, M.Socksaddr{Fqdn: "localhost", Port: echoPort})
	exchangeTCP(t, localhostConn, "hello-dns")
	_ = localhostConn.Close()
	rec.waitEvent(t, "CIDR DNS resolved_ip log", func(ev logEvent) bool {
		resolved, _ := ev.Attrs["resolved_ip"].(string)
		return ev.Msg == "request connected" &&
			ev.Attrs["domain"] == "localhost" &&
			ev.Attrs["rule"] == "routers[3]:cidr" &&
			strings.HasPrefix(resolved, "127.")
	})

	// 6. Mixed SOCKS5 UDP pure IP -> protocol=udp, destination_ip, no domain.
	control, udpSocket, _ := associate(t, mixedAddr)
	exchangeUDP(t, udpSocket, udp.addr, "udp-log-test")
	_ = control.Close()
	rec.waitEvent(t, "SOCKS5 UDP connected log", func(ev logEvent) bool {
		_, hasDomain := ev.Attrs["domain"]
		return ev.Msg == "request connected" &&
			ev.Level == slog.LevelInfo &&
			ev.Attrs["protocol"] == "udp" &&
			ev.Attrs["source_ip"] == "127.0.0.1" &&
			ev.Attrs["destination_ip"] == "127.0.0.1" &&
			!hasDomain
	})

	// 7. Blackhole domain -> INFO "request blocked".
	assertClosedWithoutReply(t, socksConnectRequest(t, mixedAddr, M.Socksaddr{Fqdn: "blocked.example.test", Port: 443}))
	rec.waitEvent(t, "blackhole blocked log", func(ev logEvent) bool {
		return ev.Msg == "request blocked" &&
			ev.Level == slog.LevelInfo &&
			ev.Attrs["source_ip"] == "127.0.0.1" &&
			ev.Attrs["domain"] == "blocked.example.test" &&
			ev.Attrs["rule"] == "routers[0]:domain" &&
			ev.Attrs["output_key"] == "drop"
	})

	// 8. Dial failure -> WARN "request failed".
	failConn := socksConnectRequest(t, mixedAddr, M.Socksaddr{Fqdn: "broken.example.test", Port: 443})
	_ = failConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _ = io.ReadAll(failConn)
	_ = failConn.Close()
	rec.waitEvent(t, "dial failure WARN log", func(ev logEvent) bool {
		return ev.Msg == "request failed" &&
			ev.Level == slog.LevelWarn &&
			ev.Attrs["source_ip"] == "127.0.0.1" &&
			ev.Attrs["domain"] == "broken.example.test" &&
			ev.Attrs["rule"] == "routers[1]:domain" &&
			ev.Attrs["output_key"] == "dead" &&
			ev.Attrs["attempts"] == int64(1)
	})

	// 9. tcp_forward domain target -> input=tcp_forward, domain, detour_chain.
	fwdConn := dialLocalTCP(t, tcpFwdAddr)
	exchangeTCP(t, fwdConn, "tcp-forward-log")
	_ = fwdConn.Close()
	rec.waitEvent(t, "tcp_forward domain connected log", func(ev logEvent) bool {
		return ev.Msg == "request connected" &&
			ev.Level == slog.LevelInfo &&
			ev.Attrs["input"] == "tcp_forward" &&
			ev.Attrs["source_ip"] == "127.0.0.1" &&
			ev.Attrs["domain"] == "fwd.example.test" &&
			ev.Attrs["detour_chain"] == "Relay-HK -> Exit-US"
	})

	// Sanity check IP-only target has destination_ip and no domain.
	ipConn := connectThrough(t, mixedAddr, echoIPTarget)
	exchangeTCP(t, ipConn, "ip-only")
	_ = ipConn.Close()
	rec.waitEvent(t, "pure IP TCP connected log", func(ev logEvent) bool {
		_, hasDomain := ev.Attrs["domain"]
		return ev.Msg == "request connected" &&
			ev.Attrs["protocol"] == "tcp" &&
			ev.Attrs["destination"] == echoIPTarget.String() &&
			ev.Attrs["destination_ip"] == "127.0.0.1" &&
			!hasDomain
	})
}

func TestEndToEndVMessInputAccessLogging(t *testing.T) {
	const vmessUUID = "00000000-0000-4000-8000-000000000099"
	rec := captureLogs(t, slog.LevelInfo)

	echo := listenTCP(t)
	accept(t, echo, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	echoPort := uint16(echo.Addr().(*net.TCPAddr).Port)
	udp := startUDP(t, false, true)

	downstreamCfg := parseConfig(t, fmt.Sprintf(`
outputs:
  - {key: direct, type: direct}
input_groups:
  - inputs:
      - type: vmess
        options:
          listen: '127.0.0.1:0'
          uuid: %q
          alter_id: 0
    routers:
      - {type: all, output_key: direct}
`, vmessUUID))
	downstreamAddrs, _ := runSelector(t, downstreamCfg)
	vmessAddr := downstreamAddrs[0].String()

	edgeCfg := parseConfig(t, fmt.Sprintf(`
outputs:
  - key: vmess_out
    type: vmess
    options:
      name: VMess-Downstream
      server: %q
      uuid: %q
      alter_id: 0
      security: auto
      transport: tcp
input_groups:
  - inputs:
      - type: socks5
        options: {listen: '127.0.0.1:0', username: tester, password: secret}
    routers:
      - {type: all, output_key: vmess_out}
`, vmessAddr, vmessUUID))
	edgeAddrs, _ := runSelector(t, edgeCfg)
	socksAddr := edgeAddrs[0].String()

	conn := connectThrough(t, socksAddr, M.Socksaddr{Fqdn: "localhost", Port: echoPort})
	exchangeTCP(t, conn, "vmess-tcp-log")
	_ = conn.Close()

	control, udpSocket, _ := associate(t, socksAddr)
	exchangeUDP(t, udpSocket, udp.addr, "vmess-udp-log")
	_ = control.Close()

	rec.waitEvent(t, "vmess TCP input connected log", func(ev logEvent) bool {
		return ev.Msg == "request connected" &&
			ev.Level == slog.LevelInfo &&
			ev.Attrs["input"] == "vmess" &&
			ev.Attrs["protocol"] == "tcp" &&
			ev.Attrs["source_ip"] == "127.0.0.1" &&
			ev.Attrs["domain"] == "localhost" &&
			ev.Attrs["node"] == "direct"
	})
	rec.waitEvent(t, "vmess UDP input connected log", func(ev logEvent) bool {
		return ev.Msg == "request connected" &&
			ev.Level == slog.LevelInfo &&
			ev.Attrs["input"] == "vmess" &&
			ev.Attrs["protocol"] == "udp" &&
			ev.Attrs["source_ip"] == "127.0.0.1" &&
			ev.Attrs["destination_ip"] == "127.0.0.1" &&
			ev.Attrs["node"] == "direct"
	})
}
