package service_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	v1 "github.com/fatedier/frp/pkg/config/v1"
	frpserver "github.com/fatedier/frp/server"
	"github.com/sagernet/sing-vmess"
	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/control"
	"proxy-selector/internal/strategy"
)

func reserveTCPPort(t *testing.T) int {
	t.Helper()
	ln := listenTCP(t)
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func startInProcessFRPS(t *testing.T, bindPort int, token string) {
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

func TestFRPVMessServiceRoutingControlAndLogging(t *testing.T) {
	const (
		frpToken  = "super-secret-frp-token"
		vmessUUID = "00000000-0000-4000-8000-000000000077"
	)
	rec := captureLogs(t, slog.LevelDebug)

	bindPort := reserveTCPPort(t)
	remotePort := reserveTCPPort(t)
	startInProcessFRPS(t, bindPort, frpToken)

	relay, relayRequests := recordingRelay(t, directFixtureRoute)
	echo := listenTCP(t)
	accept(t, echo, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	echoTarget := M.SocksaddrFromNet(echo.Addr()).Unwrap()
	udp := startUDP(t, false, true)

	blocked := listenTCP(t)
	accept(t, blocked, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	blockedTarget := M.SocksaddrFromNet(blocked.Addr()).Unwrap()

	// Long-lived TCP sink to observe and close an active frp_vmess connection via control plane.
	holdCh := make(chan struct{})
	t.Cleanup(func() { close(holdCh) })
	hold := listenTCP(t)
	accept(t, hold, func(conn net.Conn) {
		var b [4]byte
		if _, err := io.ReadFull(conn, b[:]); err != nil {
			return
		}
		_, _ = conn.Write(b[:])
		<-holdCh
	})
	holdTarget := M.SocksaddrFromNet(hold.Addr()).Unwrap()

	_, ctlClient := runSelectorWithControl(t, fmt.Sprintf(`
outputs:
  - {key: up, type: socks5, options: {server: %q}}
  - {key: drop, type: blackhole}
input_groups:
  - inputs:
      - type: mixed
        options: {listen: '127.0.0.1:0', username: tester, password: secret}
      - type: frp_vmess
        options:
          frp:
            server: '127.0.0.1:%d'
            token: %q
            proxy_name: 'edge-vmess'
            remote_port: %d
          uuid: %q
    routers:
      - {type: port, options: {ports: '%d'}, output_key: drop}
      - {type: all, output_key: up}
`, relay, bindPort, frpToken, remotePort, vmessUUID, blockedTarget.Port))

	// Wait until frp_vmess reports running in control status and verify secret redaction.
	var lastStatus control.StatusResponse
	waitFor(t, "frp_vmess running in control status", func() bool {
		st, err := ctlClient.Status(t.Context())
		if err != nil {
			return false
		}
		lastStatus = st
		for _, in := range st.Inputs {
			if in.Type == "frp_vmess" && in.State == "running" {
				return true
			}
		}
		return false
	})
	rawStatus, _ := json.Marshal(lastStatus)
	if strings.Contains(string(rawStatus), frpToken) || strings.Contains(string(rawStatus), vmessUUID) {
		t.Fatalf("control status leaked frp_vmess secrets: %s", string(rawStatus))
	}

	vmessClient, err := vmess.NewClient(vmessUUID, "auto", 0)
	if err != nil {
		t.Fatal(err)
	}
	frpPublicAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(remotePort))

	// 1. TCP forwarding via frp_vmess.
	rawTCP, err := net.DialTimeout("tcp", frpPublicAddr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial frp_vmess TCP: %v", err)
	}
	_ = rawTCP.SetDeadline(time.Now().Add(3 * time.Second))
	clientTCPAddr := rawTCP.LocalAddr().(*net.TCPAddr)
	stream, err := vmessClient.DialConn(rawTCP, echoTarget)
	if err != nil {
		t.Fatalf("VMess DialConn: %v", err)
	}
	msg := []byte("frp-vmess-service-tcp")
	if _, err := stream.Write(msg); err != nil {
		t.Fatal(err)
	}
	reply := make([]byte, len(msg))
	if _, err := io.ReadFull(stream, reply); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(reply, msg) {
		t.Fatalf("TCP reply = %q, want %q", reply, msg)
	}
	_ = stream.Close()
	_ = rawTCP.Close()
	requireRelayRequest(t, relayRequests, strategy.TCP, echoTarget)

	// 2. UDP forwarding via frp_vmess.
	rawUDP, err := net.DialTimeout("tcp", frpPublicAddr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial frp_vmess UDP: %v", err)
	}
	_ = rawUDP.SetDeadline(time.Now().Add(3 * time.Second))
	pktConn, err := vmessClient.DialPacketConn(rawUDP, udp.addr)
	if err != nil {
		t.Fatalf("VMess DialPacketConn: %v", err)
	}
	udpMsg := []byte("frp-vmess-service-udp")
	if _, err := pktConn.WriteTo(udpMsg, udp.addr); err != nil {
		t.Fatal(err)
	}
	recv := buf.NewSize(4096)
	defer recv.Release()
	if _, err := pktConn.ReadPacket(recv); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(recv.Bytes(), udpMsg) {
		t.Fatalf("UDP reply = %q, want %q", recv.Bytes(), udpMsg)
	}
	_ = pktConn.Close()
	_ = rawUDP.Close()
	requireRelayRequest(t, relayRequests, strategy.UDP, udp.addr)

	// 3. Blackhole route drops traffic cleanly via frp_vmess.
	rawBlocked, err := net.DialTimeout("tcp", frpPublicAddr, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = rawBlocked.SetDeadline(time.Now().Add(2 * time.Second))
	blockedStream, err := vmessClient.DialConn(rawBlocked, blockedTarget)
	if err == nil {
		_, _ = blockedStream.Write([]byte("drop"))
		var one [1]byte
		if _, rerr := blockedStream.Read(one[:]); rerr == nil {
			t.Fatal("expected blackhole target to close connection")
		}
		_ = blockedStream.Close()
	}
	_ = rawBlocked.Close()

	// 4. Verify active connection tracking and remote close via control plane.
	rawHold, err := net.DialTimeout("tcp", frpPublicAddr, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer rawHold.Close()
	holdStream, err := vmessClient.DialConn(rawHold, holdTarget)
	if err != nil {
		t.Fatal(err)
	}
	defer holdStream.Close()
	if _, err := holdStream.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	var pong [4]byte
	if _, err := io.ReadFull(holdStream, pong[:]); err != nil {
		t.Fatal(err)
	}

	var trackedID uint64
	waitFor(t, "frp_vmess active connection tracked", func() bool {
		conns, err := ctlClient.Connections(t.Context(), control.ConnectionFilter{Input: "frp_vmess"})
		if err != nil {
			return false
		}
		for _, c := range conns.Connections {
			if c.Input == "frp_vmess" && c.InputProtocol == "vmess" && c.Destination == holdTarget.String() {
				trackedID = c.ID
				return true
			}
		}
		return false
	})
	closeResp, err := ctlClient.CloseConnection(t.Context(), trackedID)
	if err != nil || closeResp.Closed != 1 {
		t.Fatalf("CloseConnection(%d) = (%+v, %v), want closed=1", trackedID, closeResp, err)
	}
	_ = rawHold.SetReadDeadline(time.Now().Add(2 * time.Second))
	var afterClose [1]byte
	if _, err := holdStream.Read(afterClose[:]); err == nil {
		t.Fatal("expected holdStream to close after control CloseConnection")
	}

	// 5. Verify access logs and bridged frp slog entries.
	rec.waitEvent(t, "frp_vmess connected access log", func(ev logEvent) bool {
		return ev.Msg == "request connected" &&
			ev.Attrs["input"] == "frp_vmess" &&
			ev.Attrs["input_protocol"] == "vmess" &&
			ev.Attrs["source_ip"] == clientTCPAddr.IP.String()
	})
	rec.waitEvent(t, "bridged frp slog entry", func(ev logEvent) bool {
		return ev.Attrs["component"] == "frp"
	})
}

func TestFRPVMessUnreachableFRPSDoesNotBlockOtherInputs(t *testing.T) {
	deadPort := reserveTCPPort(t)
	remotePort := reserveTCPPort(t)

	relay, relayRequests := recordingRelay(t, directFixtureRoute)
	echo := listenTCP(t)
	accept(t, echo, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	echoTarget := M.SocksaddrFromNet(echo.Addr()).Unwrap()

	svc, ctlClient := runSelectorWithControl(t, fmt.Sprintf(`
outputs:
  - {key: up, type: socks5, options: {server: %q}}
input_groups:
  - inputs:
      - type: mixed
        options: {listen: '127.0.0.1:0', username: tester, password: secret}
      - type: frp_vmess
        options:
          frp:
            server: '127.0.0.1:%d'
            remote_port: %d
            transport:
              dial_server_timeout: 1s
          uuid: '00000000-0000-4000-8000-000000000088'
    routers:
      - {type: all, output_key: up}
`, relay, deadPort, remotePort))

	mixedAddr := svc.Addrs()[0].String()
	exchangeTCP(t, connectThrough(t, mixedAddr, echoTarget), "mixed-still-works-without-frps")
	requireRelayRequest(t, relayRequests, strategy.TCP, echoTarget)

	status, err := ctlClient.Status(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, in := range status.Inputs {
		if in.Type == "frp_vmess" {
			found = true
			if in.State != "connecting" {
				t.Fatalf("frp_vmess state = %q, want connecting", in.State)
			}
		}
	}
	if !found {
		t.Fatalf("frp_vmess missing from control status: %+v", status.Inputs)
	}
}
