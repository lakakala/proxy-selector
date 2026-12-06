package vmessinput

import (
	"bytes"
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/sagernet/sing-vmess"
	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/forward"
	"proxy-selector/internal/outbound"
	"proxy-selector/internal/routing"
	"proxy-selector/internal/strategy"
)

const testUUID = "00000000-0000-4000-8000-000000000001"

func directRouter() forward.Router {
	direct := outbound.NewDirect()
	return forward.Router{Select: func(routing.Request) (strategy.Selection, error) {
		return strategy.Selection{Candidates: []strategy.Candidate{{Node: direct}}}, nil
	}}
}

func startVMessServer(t *testing.T, cfg Config, router forward.Router) string {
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
				t.Errorf("VMess server exited with error: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Error("VMess server did not shut down cleanly")
		}
	})
	return endpoint.Addr().String()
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
	cfg.UUID = testUUID
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() error = %v", err)
	}

	invalid := []struct {
		name string
		edit func(*Config)
		want string
	}{
		{"missing uuid", func(c *Config) { c.UUID = "" }, "uuid"},
		{"invalid uuid", func(c *Config) { c.UUID = "not-a-uuid" }, "uuid"},
		{"bad listen", func(c *Config) { c.Listen = "127.0.0.1" }, "listen"},
		{"negative alter_id", func(c *Config) { c.AlterID = -1 }, "alter_id"},
		{"oversized alter_id", func(c *Config) { c.AlterID = 65536 }, "alter_id"},
		{"zero handshake", func(c *Config) { c.HandshakeTimeout = 0 }, "handshake_timeout"},
		{"zero udp idle", func(c *Config) { c.UDPIdleTimeout = 0 }, "udp_idle_timeout"},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			c := DefaultConfig()
			c.UUID = testUUID
			tc.edit(&c)
			err := c.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate() = %v, want error containing %q", err, tc.want)
			}
		})
	}
}

func TestVMessInputTCPAndUDPForAEADAndLegacy(t *testing.T) {
	tcpDst := startTCPEcho(t)
	udpDst := startUDPEcho(t)

	for _, tc := range []struct {
		name    string
		alterID int
	}{
		{"aead", 0},
		{"legacy", 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.Listen = "127.0.0.1:0"
			cfg.UUID = testUUID
			cfg.AlterID = tc.alterID
			addr := startVMessServer(t, cfg, directRouter())

			client, err := vmess.NewClient(testUUID, "auto", tc.alterID)
			if err != nil {
				t.Fatal(err)
			}

			// TCP round trip + half-close read-all verification.
			rawTCP, err := net.DialTimeout("tcp", addr, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer rawTCP.Close()
			_ = rawTCP.SetDeadline(time.Now().Add(2 * time.Second))
			stream, err := client.DialConn(rawTCP, tcpDst)
			if err != nil {
				t.Fatal(err)
			}
			payload := []byte("vmess-tcp-" + tc.name)
			if _, err := stream.Write(payload); err != nil {
				t.Fatal(err)
			}
			got := make([]byte, len(payload))
			if _, err := io.ReadFull(stream, got); err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("TCP echo = %q %v", string(got), err)
			}
			_ = stream.Close()

			// UDP round trip.
			rawUDP, err := net.DialTimeout("tcp", addr, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer rawUDP.Close()
			_ = rawUDP.SetDeadline(time.Now().Add(2 * time.Second))
			packets, err := client.DialPacketConn(rawUDP, udpDst)
			if err != nil {
				t.Fatal(err)
			}
			udpPayload := []byte("vmess-udp-" + tc.name)
			if _, err := packets.WriteTo(udpPayload, udpDst); err != nil {
				t.Fatal(err)
			}
			pktBuf := buf.NewSize(65536)
			defer pktBuf.Release()
			from, err := packets.ReadPacket(pktBuf)
			if err != nil || from != udpDst || !bytes.Equal(pktBuf.Bytes(), udpPayload) {
				t.Fatalf("UDP echo = %q from=%v err=%v", string(pktBuf.Bytes()), from, err)
			}
			_ = packets.Close()
		})
	}
}

func TestVMessInputXUDPAndWrongUUIDAndBlackhole(t *testing.T) {
	udpDst1 := startUDPEcho(t)
	udpDst2 := startUDPEcho(t)
	tcpDst := startTCPEcho(t)

	cfg := DefaultConfig()
	cfg.Listen = "127.0.0.1:0"
	cfg.UUID = testUUID
	cfg.HandshakeTimeout = 150 * time.Millisecond
	cfg.UDPIdleTimeout = 200 * time.Millisecond

	direct := outbound.NewDirect()
	router := forward.Router{Select: func(req routing.Request) (strategy.Selection, error) {
		if req.Destination.Port == tcpDst.Port {
			return strategy.Selection{}, forward.ErrBlackhole
		}
		return strategy.Selection{Candidates: []strategy.Candidate{{Node: direct}}}, nil
	}}
	addr := startVMessServer(t, cfg, router)

	// 1. Wrong UUID is rejected by server.
	wrongClient, err := vmess.NewClient("00000000-0000-4000-8000-000000000099", "auto", 0)
	if err != nil {
		t.Fatal(err)
	}
	rawWrong, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer rawWrong.Close()
	_ = rawWrong.SetDeadline(time.Now().Add(time.Second))
	wrongStream, err := wrongClient.DialConn(rawWrong, udpDst1)
	if err == nil {
		_, _ = wrongStream.Write([]byte("ping"))
		var b [1]byte
		if _, readErr := wrongStream.Read(b[:]); readErr == nil {
			t.Fatal("wrong UUID unexpectedly received data")
		}
	}

	// 2. Blackhole closes TCP stream cleanly.
	goodClient, err := vmess.NewClient(testUUID, "auto", 0)
	if err != nil {
		t.Fatal(err)
	}
	rawBlocked, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer rawBlocked.Close()
	_ = rawBlocked.SetDeadline(time.Now().Add(time.Second))
	blockedStream, err := goodClient.DialConn(rawBlocked, tcpDst)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = blockedStream.Write([]byte("blocked"))
	var b [1]byte
	if _, err := blockedStream.Read(b[:]); err == nil {
		t.Fatal("blackhole route did not close VMess TCP stream")
	}

	// 3. XUDP (CommandMux) handles multi-destination UDP and survives past HandshakeTimeout.
	rawXUDP, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer rawXUDP.Close()
	_ = rawXUDP.SetDeadline(time.Now().Add(3 * time.Second))
	xudp, err := goodClient.DialXUDPPacketConn(rawXUDP, udpDst1)
	if err != nil {
		t.Fatal(err)
	}
	defer xudp.Close()

	checkXUDP := func(dst M.Socksaddr, msg string) {
		t.Helper()
		if _, err := xudp.WriteTo([]byte(msg), dst); err != nil {
			t.Fatalf("XUDP write to %v failed: %v", dst, err)
		}
		pktBuf := buf.NewSize(65536)
		defer pktBuf.Release()
		from, err := xudp.ReadPacket(pktBuf)
		if err != nil || from.Unwrap() != dst || string(pktBuf.Bytes()) != msg {
			t.Fatalf("XUDP reply = %q from=%v err=%v, want %q from %v", string(pktBuf.Bytes()), from, err, msg, dst)
		}
	}
	checkXUDP(udpDst1, "first-xudp")
	// Wait past HandshakeTimeout (150ms) while keeping below UDPIdleTimeout (200ms) to verify
	// outer TCP handshake deadline was cleared on CommandMux sessions.
	time.Sleep(160 * time.Millisecond)
	checkXUDP(udpDst2, "second-xudp-after-handshake-timeout")
}
