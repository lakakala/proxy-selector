package frpinput

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	v1 "github.com/fatedier/frp/pkg/config/v1"
	frpserver "github.com/fatedier/frp/server"
)

func reservePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func startTestFRPS(t *testing.T, bindPort int, token string) (stop func()) {
	t.Helper()
	cfg := &v1.ServerConfig{
		BindAddr: "127.0.0.1",
		BindPort: bindPort,
		Auth: v1.AuthServerConfig{
			Method: v1.AuthMethodToken,
			Token:  token,
		},
	}
	if err := cfg.Complete(); err != nil {
		t.Fatal(err)
	}
	svr, err := frpserver.NewService(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		svr.Run(ctx)
	}()

	var stopOnce sync.Once
	stopFn := func() {
		stopOnce.Do(func() {
			cancel()
			_ = svr.Close()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Errorf("frps on port %d did not exit cleanly", bindPort)
			}
		})
	}
	t.Cleanup(stopFn)
	return stopFn
}

func waitUntil(t *testing.T, desc string, timeout time.Duration, pred func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if pred() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestConfigValidateAndHelpers(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Server = "frps.example.com:7000"
	cfg.Token = "top-secret-token"
	cfg.User = "edge-a"
	cfg.RemotePort = 10086
	if err := cfg.Validate("frp_vmess.frp"); err != nil {
		t.Fatalf("Validate() error = %v", err)
	}
	if got := cfg.EffectiveProxyName("vmess"); got != "vmess-10086" {
		t.Fatalf("EffectiveProxyName = %q, want vmess-10086", got)
	}
	if got := cfg.FullProxyName("vmess"); got != "edge-a.vmess-10086" {
		t.Fatalf("FullProxyName = %q, want edge-a.vmess-10086", got)
	}
	addr := cfg.ListenAddress("vmess")
	if strings.Contains(addr, cfg.Token) {
		t.Fatalf("ListenAddress leaked token: %q", addr)
	}
	if addr != "frp://frps.example.com:7000/edge-a.vmess-10086->:10086" {
		t.Fatalf("ListenAddress = %q", addr)
	}

	resolved, err := Config{
		Server:     "frps.example.com:7000",
		RemotePort: 10086,
		Transport: TransportConfig{
			TLS: TLSConfig{
				CertFile:      "certs/client.crt",
				KeyFile:       "certs/client.key",
				TrustedCAFile: "/etc/ssl/ca.crt",
			},
		},
	}.ResolvePaths("/srv/proxy-selector")
	if err != nil {
		t.Fatalf("ResolvePaths() error = %v", err)
	}
	if resolved.Transport.TLS.CertFile != filepath.Clean("/srv/proxy-selector/certs/client.crt") ||
		resolved.Transport.TLS.KeyFile != filepath.Clean("/srv/proxy-selector/certs/client.key") ||
		resolved.Transport.TLS.TrustedCAFile != "/etc/ssl/ca.crt" {
		t.Fatalf("unexpected resolved TLS paths: %+v", resolved.Transport.TLS)
	}

	invalid := []struct {
		name string
		edit func(*Config)
		want string
	}{
		{"missing server", func(c *Config) { c.Server = "" }, "server"},
		{"server without port", func(c *Config) { c.Server = "frps.example.com" }, "host:port"},
		{"server zero port", func(c *Config) { c.Server = "frps.example.com:0" }, "nonzero"},
		{"unspecified server ip", func(c *Config) { c.Server = "0.0.0.0:7000" }, "concrete host"},
		{"remote_port zero", func(c *Config) { c.RemotePort = 0 }, "remote_port"},
		{"remote_port overflow", func(c *Config) { c.RemotePort = 70000 }, "remote_port"},
		{"user whitespace", func(c *Config) { c.User = "bad user" }, "user"},
		{"proxy_name whitespace", func(c *Config) { c.ProxyName = "bad name" }, "proxy_name"},
		{"unknown protocol", func(c *Config) { c.Transport.Protocol = "udp" }, "protocol"},
		{"negative pool_count", func(c *Config) { c.Transport.PoolCount = -1 }, "pool_count"},
		{"subsecond dial timeout", func(c *Config) { c.Transport.DialServerTimeout = 500 * time.Millisecond }, "whole number of seconds"},
		{"fractional heartbeat", func(c *Config) { c.Transport.HeartbeatInterval = 1500 * time.Millisecond }, "whole number of seconds"},
		{"heartbeat timeout < interval", func(c *Config) {
			c.Transport.HeartbeatInterval = 30 * time.Second
			c.Transport.HeartbeatTimeout = 10 * time.Second
		}, "heartbeat_timeout"},
		{"bad bandwidth limit", func(c *Config) { c.Transport.BandwidthLimit = "10GB" }, "bandwidth_limit"},
		{"negative bandwidth limit", func(c *Config) { c.Transport.BandwidthLimit = "-1MB" }, "bandwidth_limit"},
		{"bandwidth mode without limit", func(c *Config) { c.Transport.BandwidthLimitMode = "client" }, "bandwidth_limit_mode"},
		{"bad bandwidth mode", func(c *Config) {
			c.Transport.BandwidthLimit = "1MB"
			c.Transport.BandwidthLimitMode = "both"
		}, "bandwidth_limit_mode"},
		{"wss with tls disabled", func(c *Config) {
			c.Transport.Protocol = "wss"
			c.Transport.TLS.Enable = boolPtr(false)
		}, "wss"},
		{"tls disabled with server_name", func(c *Config) {
			c.Transport.TLS.Enable = boolPtr(false)
			c.Transport.TLS.ServerName = "frps.example.com"
		}, "tls.enable"},
		{"unpaired cert_file", func(c *Config) { c.Transport.TLS.CertFile = "client.crt" }, "set together"},
		{"invalid server_name", func(c *Config) { c.Transport.TLS.ServerName = "bad/name" }, "server_name"},
	}

	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			c := DefaultConfig()
			c.Server = "frps.example.com:7000"
			c.RemotePort = 10086
			tc.edit(&c)
			err := c.Validate("frp_vmess.frp")
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate() = %v, want error containing %q", err, tc.want)
			}
		})
	}
}

func TestParseFRPLogLineAndBridge(t *testing.T) {
	for _, tc := range []struct {
		line      string
		wantLevel slog.Level
		wantMsg   string
	}{
		{"2026-12-24 16:00:00.000 [E] [service.go:10] connect error", slog.LevelError, "[service.go:10] connect error"},
		{"2026-12-24 16:00:00.000 [W] reconnect warning", slog.LevelWarn, "reconnect warning"},
		{"2026-12-24 16:00:00.000 [I] login success", slog.LevelInfo, "login success"},
		{"2026-12-24 16:00:00.000 [D] debug msg", slog.LevelDebug, "debug msg"},
		{"2026-12-24 16:00:00.000 [T] trace msg", slog.LevelDebug, "trace msg"},
		{"plain message", slog.LevelInfo, "plain message"},
	} {
		lvl, msg := parseFRPLogLine(tc.line)
		if lvl != tc.wantLevel || msg != tc.wantMsg {
			t.Fatalf("parseFRPLogLine(%q) = (%v, %q), want (%v, %q)", tc.line, lvl, msg, tc.wantLevel, tc.wantMsg)
		}
	}

	var buf bytes.Buffer
	orig := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})))
	t.Cleanup(func() { slog.SetDefault(orig) })

	n, err := (slogBridgeWriter{}).Write([]byte("2026-12-24 [I] hello frp\n2026-12-24 [D] hidden debug\n"))
	if err != nil || n == 0 {
		t.Fatalf("Write() = (%d, %v)", n, err)
	}
	out := buf.String()
	if !strings.Contains(out, `"component":"frp"`) || !strings.Contains(out, `"msg":"hello frp"`) {
		t.Fatalf("expected JSON slog output, got: %s", out)
	}
	if strings.Contains(out, "hidden debug") {
		t.Fatalf("debug line should be filtered at info level: %s", out)
	}
}

func TestEndpointEndToEndEncryptionSourceAddrAndReconnect(t *testing.T) {
	const token = "frp-integration-secret"
	bindPort := reservePort(t)
	remotePort := reservePort(t)

	// Start Endpoint BEFORE frps is listening to verify async login_fail_exit=false behavior.
	cfg := DefaultConfig()
	cfg.Server = fmt.Sprintf("127.0.0.1:%d", bindPort)
	cfg.Token = token
	cfg.User = "edge-a"
	cfg.ProxyName = "echo-tunnel"
	cfg.RemotePort = remotePort
	cfg.Transport.UseEncryption = true
	cfg.Transport.UseCompression = true
	cfg.Transport.DialServerTimeout = 2 * time.Second

	var (
		mu             sync.Mutex
		lastRemoteAddr string
		closeCalls     int
	)
	ep, err := NewEndpoint(cfg, "vmess", func(_ context.Context) (func(net.Conn), func() error, error) {
		handle := func(conn net.Conn) {
			defer conn.Close()
			mu.Lock()
			lastRemoteAddr = conn.RemoteAddr().String()
			mu.Unlock()
			_, _ = io.Copy(conn, conn)
		}
		closeFn := func() error {
			mu.Lock()
			closeCalls++
			mu.Unlock()
			return nil
		}
		return handle, closeFn, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- ep.Serve(ctx) }()

	// Give frpc a moment while frps is down: Serve must NOT exit and status must not be running.
	time.Sleep(150 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("Endpoint.Serve exited while frps was unreachable: %v", err)
	default:
	}
	if st := ep.Status(); st.State == "running" {
		t.Fatalf("unexpected running status before frps starts: %+v", st)
	}

	// Start frps and verify Endpoint auto-connects and reports running.
	stopFRPS1 := startTestFRPS(t, bindPort, token)
	waitUntil(t, "frp proxy running", 10*time.Second, func() bool {
		return ep.Status().State == "running"
	})
	if st := ep.Status(); strings.Contains(st.Error, token) || strings.Contains(st.State, token) {
		t.Fatalf("Status leaked token: %+v", st)
	}

	assertEcho := func(payload string) {
		t.Helper()
		conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(remotePort)), 3*time.Second)
		if err != nil {
			t.Fatalf("dial frps remote_port %d: %v", remotePort, err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
		localAddr := conn.LocalAddr().String()
		if _, err := conn.Write([]byte(payload)); err != nil {
			t.Fatalf("write payload: %v", err)
		}
		reply := make([]byte, len(payload))
		if _, err := io.ReadFull(conn, reply); err != nil {
			t.Fatalf("read reply: %v", err)
		}
		if string(reply) != payload {
			t.Fatalf("reply = %q, want %q", string(reply), payload)
		}
		mu.Lock()
		gotRemote := lastRemoteAddr
		mu.Unlock()
		if gotRemote != localAddr {
			t.Fatalf("pluginConn.RemoteAddr() = %q, want real external client addr %q", gotRemote, localAddr)
		}
	}

	assertEcho("hello-through-frp-1")

	// Restart frps to verify automatic reconnect while preserving the shared handler.
	stopFRPS1()
	time.Sleep(150 * time.Millisecond)
	stopFRPS2 := startTestFRPS(t, bindPort, token)
	defer stopFRPS2()

	waitUntil(t, "frp proxy reconnected and serving", 15*time.Second, func() bool {
		if ep.Status().State != "running" {
			return false
		}
		conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(remotePort)), 500*time.Millisecond)
		if err != nil {
			return false
		}
		_ = conn.SetDeadline(time.Now().Add(500 * time.Millisecond))
		_, err = conn.Write([]byte("ping"))
		if err != nil {
			_ = conn.Close()
			return false
		}
		buf := make([]byte, 4)
		_, err = io.ReadFull(conn, buf)
		_ = conn.Close()
		return err == nil && string(buf) == "ping"
	})
	assertEcho("hello-after-reconnect")

	// Shutdown cleanly and confirm handler closeFn ran once.
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Endpoint.Serve exit error = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Endpoint.Serve did not exit after cancel")
	}
	mu.Lock()
	gotClose := closeCalls
	mu.Unlock()
	if gotClose != 1 {
		t.Fatalf("handler closeCalls = %d, want 1", gotClose)
	}
}
