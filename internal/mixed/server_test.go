package mixed

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/forward"
	"proxy-selector/internal/outbound"
	"proxy-selector/internal/routing"
	"proxy-selector/internal/strategy"
)

func directRouter() forward.Router {
	direct := outbound.NewDirect()
	return forward.Router{Select: func(routing.Request) (strategy.Selection, error) {
		return strategy.Selection{Candidates: []strategy.Candidate{{Node: direct}}}, nil
	}}
}

func startMixedServer(t *testing.T, cfg Config, router forward.Router) string {
	t.Helper()
	endpoint, err := cfg.Bind(t.Context(), router)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- endpoint.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("mixed server exited with error: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Error("mixed server did not shut down cleanly")
		}
	})
	return endpoint.Addr().String()
}

func TestConfigValidate(t *testing.T) {
	valid := DefaultConfig()
	if err := valid.Validate(); err != nil {
		t.Fatalf("DefaultConfig().Validate() error = %v", err)
	}
	valid.Username = "alice"
	valid.Password = "secret"
	if err := valid.Validate(); err != nil {
		t.Fatalf("Validate() with auth error = %v", err)
	}

	invalid := []struct {
		name string
		edit func(*Config)
		want string
	}{
		{"bad listen", func(c *Config) { c.Listen = "invalid" }, "listen"},
		{"partial auth", func(c *Config) { c.Username = "alice" }, "password"},
		{"colon username", func(c *Config) { c.Username, c.Password = "a:b", "pw" }, "colon"},
		{"long username", func(c *Config) { c.Username, c.Password = strings.Repeat("a", 256), "pw" }, "255"},
		{"zero handshake", func(c *Config) { c.HandshakeTimeout = 0 }, "handshake_timeout"},
		{"zero read header", func(c *Config) { c.ReadHeaderTimeout = 0 }, "read_header_timeout"},
		{"zero udp idle", func(c *Config) { c.UDPIdleTimeout = 0 }, "udp_idle_timeout"},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			tc.edit(&cfg)
			err := cfg.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate() = %v, want error containing %q", err, tc.want)
			}
		})
	}
}

func TestMixedServesHTTPConnectSOCKS5TCPAndUDPOnSinglePort(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "hello:"+r.URL.Path)
	}))
	t.Cleanup(origin.Close)

	tcpEcho, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tcpEcho.Close() })
	go func() {
		for {
			c, err := tcpEcho.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = io.Copy(conn, conn)
			}(c)
		}
	}()

	udpEcho, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = udpEcho.Close() })
	go func() {
		buf := make([]byte, 4096)
		for {
			n, from, err := udpEcho.ReadFromUDP(buf)
			if err != nil {
				return
			}
			_, _ = udpEcho.WriteToUDP(buf[:n], from)
		}
	}()

	cfg := DefaultConfig()
	cfg.Listen = "127.0.0.1:0"
	cfg.Username = "tester"
	cfg.Password = "secret"
	addr := startMixedServer(t, cfg, directRouter())

	// 1. HTTP forward proxy with Basic auth.
	proxyURL, err := url.Parse("http://tester:secret@" + addr)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)}}
	t.Cleanup(client.CloseIdleConnections)
	resp, err := client.Get(origin.URL + "/mixed")
	if err != nil {
		t.Fatalf("HTTP GET via mixed failed: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK || string(body) != "hello:/mixed" {
		t.Fatalf("HTTP GET response = %d %q %v", resp.StatusCode, string(body), err)
	}

	// 2. HTTP wrong auth rejected with 407.
	badProxyURL, _ := url.Parse("http://tester:wrong@" + addr)
	badClient := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(badProxyURL)}}
	t.Cleanup(badClient.CloseIdleConnections)
	resp, err = badClient.Get(origin.URL + "/denied")
	if err != nil {
		t.Fatalf("HTTP GET with bad auth error = %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusProxyAuthRequired {
		t.Fatalf("HTTP bad auth status = %d, want 407", resp.StatusCode)
	}

	// 3. HTTP CONNECT tunnel with TCP echo.
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	authHeader := base64.StdEncoding.EncodeToString([]byte("tester:secret"))
	reqText := "CONNECT " + tcpEcho.Addr().String() + " HTTP/1.1\r\nHost: " + tcpEcho.Addr().String() + "\r\nProxy-Authorization: Basic " + authHeader + "\r\n\r\n"
	if _, err := io.WriteString(conn, reqText); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(conn)
	httpResp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
	if err != nil || httpResp.StatusCode != http.StatusOK {
		t.Fatalf("CONNECT failed: resp=%v err=%v", httpResp, err)
	}
	if _, err := io.WriteString(conn, "connect-echo"); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len("connect-echo"))
	if _, err := io.ReadFull(br, got); err != nil || string(got) != "connect-echo" {
		t.Fatalf("CONNECT echo = %q %v", string(got), err)
	}

	// 4. SOCKS5 TCP CONNECT on the same port.
	s5Conn := dialSOCKS5(t, addr, "tester", "secret", 0x01, M.SocksaddrFromNet(tcpEcho.Addr()).Unwrap())
	defer s5Conn.Close()
	_ = s5Conn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.WriteString(s5Conn, "socks5-tcp"); err != nil {
		t.Fatal(err)
	}
	gotS5 := make([]byte, len("socks5-tcp"))
	if _, err := io.ReadFull(s5Conn, gotS5); err != nil || string(gotS5) != "socks5-tcp" {
		t.Fatalf("SOCKS5 TCP echo = %q %v", string(gotS5), err)
	}

	// 5. SOCKS5 UDP ASSOCIATE on the same port.
	control, relay := associateSOCKS5UDP(t, addr, "tester", "secret")
	defer control.Close()
	udpClient, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer udpClient.Close()
	_ = udpClient.SetDeadline(time.Now().Add(2 * time.Second))
	udpDst := M.SocksaddrFromNet(udpEcho.LocalAddr()).Unwrap()
	var packet bytes.Buffer
	packet.Write([]byte{0, 0, 0})
	if err := M.SocksaddrSerializer.WriteAddrPort(&packet, udpDst); err != nil {
		t.Fatal(err)
	}
	packet.WriteString("socks5-udp")
	if _, err := udpClient.WriteToUDP(packet.Bytes(), relay.UDPAddr()); err != nil {
		t.Fatal(err)
	}
	replyBuf := make([]byte, 2048)
	n, _, err := udpClient.ReadFromUDP(replyBuf)
	if err != nil {
		t.Fatalf("SOCKS5 UDP read failed: %v", err)
	}
	reader := bytes.NewReader(replyBuf[3:n])
	fromAddr, err := M.SocksaddrSerializer.ReadAddrPort(reader)
	if err != nil || fromAddr.Unwrap() != udpDst {
		t.Fatalf("SOCKS5 UDP source = %v %v, want %v", fromAddr, err, udpDst)
	}
	payload := string(replyBuf[n-reader.Len() : n])
	if payload != "socks5-udp" {
		t.Fatalf("SOCKS5 UDP payload = %q, want socks5-udp", payload)
	}
}

func TestMixedSilentClientTimesOutDuringSniff(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Listen = "127.0.0.1:0"
	cfg.HandshakeTimeout = 80 * time.Millisecond
	cfg.ReadHeaderTimeout = 80 * time.Millisecond
	addr := startMixedServer(t, cfg, directRouter())

	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	var b [1]byte
	_, err = conn.Read(b[:])
	if !errors.Is(err, io.EOF) {
		t.Fatalf("expected silent client to be closed on sniff timeout (EOF), got %v", err)
	}
}

func dialSOCKS5(t *testing.T, addr, user, pass string, cmd byte, dst M.Socksaddr) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write([]byte{0x05, 0x01, 0x02}); err != nil {
		t.Fatal(err)
	}
	var greeting [2]byte
	if _, err := io.ReadFull(conn, greeting[:]); err != nil || greeting != [2]byte{0x05, 0x02} {
		t.Fatalf("SOCKS5 greeting = %x %v", greeting, err)
	}
	auth := append([]byte{0x01, byte(len(user))}, []byte(user)...)
	auth = append(auth, byte(len(pass)))
	auth = append(auth, []byte(pass)...)
	if _, err := conn.Write(auth); err != nil {
		t.Fatal(err)
	}
	var authReply [2]byte
	if _, err := io.ReadFull(conn, authReply[:]); err != nil || authReply != [2]byte{0x01, 0x00} {
		t.Fatalf("SOCKS5 auth reply = %x %v", authReply, err)
	}
	var req bytes.Buffer
	req.Write([]byte{0x05, cmd, 0x00})
	if err := M.SocksaddrSerializer.WriteAddrPort(&req, dst); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(req.Bytes()); err != nil {
		t.Fatal(err)
	}
	var hdr [3]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil || hdr[0] != 0x05 || hdr[1] != 0x00 {
		t.Fatalf("SOCKS5 reply header = %x %v", hdr, err)
	}
	if _, err := M.SocksaddrSerializer.ReadAddrPort(conn); err != nil {
		t.Fatal(err)
	}
	return conn
}

func associateSOCKS5UDP(t *testing.T, addr, user, pass string) (net.Conn, M.Socksaddr) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write([]byte{0x05, 0x01, 0x02}); err != nil {
		t.Fatal(err)
	}
	var greeting [2]byte
	if _, err := io.ReadFull(conn, greeting[:]); err != nil || greeting != [2]byte{0x05, 0x02} {
		t.Fatalf("SOCKS5 UDP greeting = %x %v", greeting, err)
	}
	auth := append([]byte{0x01, byte(len(user))}, []byte(user)...)
	auth = append(auth, byte(len(pass)))
	auth = append(auth, []byte(pass)...)
	if _, err := conn.Write(auth); err != nil {
		t.Fatal(err)
	}
	var authReply [2]byte
	if _, err := io.ReadFull(conn, authReply[:]); err != nil || authReply != [2]byte{0x01, 0x00} {
		t.Fatalf("SOCKS5 UDP auth = %x %v", authReply, err)
	}
	if _, err := conn.Write([]byte{0x05, 0x03, 0x00, 0x01, 0, 0, 0, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	var hdr [3]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil || hdr[0] != 0x05 || hdr[1] != 0x00 {
		t.Fatalf("SOCKS5 UDP reply header = %x %v", hdr, err)
	}
	bound, err := M.SocksaddrSerializer.ReadAddrPort(conn)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Time{})
	return conn, bound.Unwrap()
}
