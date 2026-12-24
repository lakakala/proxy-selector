package frpvmess

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	v1 "github.com/fatedier/frp/pkg/config/v1"
	frpserver "github.com/fatedier/frp/server"
	"github.com/sagernet/sing-vmess"
	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/forward"
	"proxy-selector/internal/input"
	"proxy-selector/internal/outbound"
	"proxy-selector/internal/routing"
	"proxy-selector/internal/strategy"
)

const testUUID = "00000000-0000-4000-8000-000000000099"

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

func startTestFRPS(t *testing.T, bindPort int, token string) {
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
	t.Cleanup(func() {
		cancel()
		_ = svr.Close()
		<-done
	})
}

func startTCPEcho(t *testing.T) M.Socksaddr {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = io.Copy(conn, conn)
			}(c)
		}
	}()
	return M.SocksaddrFromNet(ln.Addr()).Unwrap()
}

func startUDPEcho(t *testing.T) M.Socksaddr {
	t.Helper()
	pc, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pc.Close() })
	go func() {
		data := make([]byte, 4096)
		for {
			n, from, err := pc.ReadFromUDP(data)
			if err != nil {
				return
			}
			_, _ = pc.WriteToUDP(data[:n], from)
		}
	}()
	return M.SocksaddrFromNet(pc.LocalAddr()).Unwrap()
}

func TestConfigValidate(t *testing.T) {
	cfg := DefaultConfig()
	cfg.FRP.Server = "frps.example.com:7000"
	cfg.FRP.Token = "secret-token"
	cfg.FRP.RemotePort = 10086
	cfg.UUID = testUUID
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() error = %v", err)
	}
	addr := cfg.ListenAddress()
	if strings.Contains(addr, cfg.FRP.Token) || strings.Contains(addr, cfg.UUID) {
		t.Fatalf("ListenAddress leaked secrets: %q", addr)
	}

	invalid := []struct {
		name string
		edit func(*Config)
		want string
	}{
		{"missing frp.server", func(c *Config) { c.FRP.Server = "" }, "frp_vmess.frp.server"},
		{"missing frp.remote_port", func(c *Config) { c.FRP.RemotePort = 0 }, "frp_vmess.frp.remote_port"},
		{"missing uuid", func(c *Config) { c.UUID = "" }, "frp_vmess.uuid"},
		{"invalid uuid", func(c *Config) { c.UUID = "bad" }, "frp_vmess.uuid"},
		{"negative alter_id", func(c *Config) { c.AlterID = -1 }, "frp_vmess.alter_id"},
		{"zero handshake_timeout", func(c *Config) { c.HandshakeTimeout = 0 }, "frp_vmess.handshake_timeout"},
		{"zero udp_idle_timeout", func(c *Config) { c.UDPIdleTimeout = 0 }, "frp_vmess.udp_idle_timeout"},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			c := DefaultConfig()
			c.FRP.Server = "frps.example.com:7000"
			c.FRP.RemotePort = 10086
			c.UUID = testUUID
			tc.edit(&c)
			err := c.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate() = %v, want error containing %q", err, tc.want)
			}
		})
	}
}

func TestFRPVMessEndToEndTCPAndUDP(t *testing.T) {
	const token = "vmess-frp-token"
	bindPort := reservePort(t)
	remotePort := reservePort(t)
	startTestFRPS(t, bindPort, token)

	tcpDst := startTCPEcho(t)
	udpDst := startUDPEcho(t)

	var (
		mu          sync.Mutex
		seenSources []netip.AddrPort
	)
	direct := outbound.NewDirect()
	router := forward.Router{
		Input: &forward.InputMeta{Type: "frp_vmess", Group: 0},
		Select: func(req routing.Request) (strategy.Selection, error) {
			meta := forward.RequestMetaFromContext(req.Context)
			mu.Lock()
			seenSources = append(seenSources, meta.Source)
			mu.Unlock()
			return strategy.Selection{Candidates: []strategy.Candidate{{Node: direct}}}, nil
		},
	}

	cfg := DefaultConfig()
	cfg.FRP.Server = fmt.Sprintf("127.0.0.1:%d", bindPort)
	cfg.FRP.Token = token
	cfg.FRP.RemotePort = remotePort
	cfg.UUID = testUUID

	ep, err := cfg.Bind(t.Context(), router)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- ep.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("frp_vmess Serve exited with error: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("frp_vmess Serve did not shut down cleanly")
		}
	})

	reporter := ep.(input.StatusReporter)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if reporter.Status().State == "running" {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if st := reporter.Status(); st.State != "running" {
		t.Fatalf("frp_vmess did not reach running state: %+v", st)
	}

	client, err := vmess.NewClient(testUUID, "auto", 0)
	if err != nil {
		t.Fatal(err)
	}
	frpPublicAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(remotePort))

	// 1. TCP via frp_vmess.
	rawTCP, err := net.DialTimeout("tcp", frpPublicAddr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial frps remote port for VMess TCP: %v", err)
	}
	defer rawTCP.Close()
	_ = rawTCP.SetDeadline(time.Now().Add(3 * time.Second))
	wantTCPSrc := rawTCP.LocalAddr().(*net.TCPAddr).AddrPort()
	stream, err := client.DialConn(rawTCP, tcpDst)
	if err != nil {
		t.Fatalf("VMess DialConn: %v", err)
	}
	payload := []byte("hello-frp-vmess-tcp")
	if _, err := stream.Write(payload); err != nil {
		t.Fatalf("write VMess TCP: %v", err)
	}
	reply := make([]byte, len(payload))
	if _, err := io.ReadFull(stream, reply); err != nil {
		t.Fatalf("read VMess TCP: %v", err)
	}
	if !bytes.Equal(reply, payload) {
		t.Fatalf("VMess TCP reply = %q, want %q", reply, payload)
	}
	_ = stream.Close()

	// 2. UDP via frp_vmess.
	rawUDP, err := net.DialTimeout("tcp", frpPublicAddr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial frps remote port for VMess UDP: %v", err)
	}
	defer rawUDP.Close()
	_ = rawUDP.SetDeadline(time.Now().Add(3 * time.Second))
	pktConn, err := client.DialPacketConn(rawUDP, udpDst)
	if err != nil {
		t.Fatalf("VMess DialPacketConn: %v", err)
	}
	udpMsg := []byte("hello-frp-vmess-udp")
	if _, err := pktConn.WriteTo(udpMsg, udpDst); err != nil {
		t.Fatalf("write VMess UDP: %v", err)
	}
	recvBuf := buf.NewSize(4096)
	defer recvBuf.Release()
	if _, err := pktConn.ReadPacket(recvBuf); err != nil {
		t.Fatalf("read VMess UDP: %v", err)
	}
	if !bytes.Equal(recvBuf.Bytes(), udpMsg) {
		t.Fatalf("VMess UDP reply = %q, want %q", recvBuf.Bytes(), udpMsg)
	}
	_ = pktConn.Close()

	mu.Lock()
	defer mu.Unlock()
	if len(seenSources) == 0 || seenSources[0] != wantTCPSrc {
		t.Fatalf("recorded sources = %v, want first source %v", seenSources, wantTCPSrc)
	}
}
