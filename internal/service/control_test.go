package service_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/control"
	"proxy-selector/internal/service"
)

func runSelectorWithControl(t *testing.T, body string) (*service.Service, *control.Client) {
	t.Helper()
	cfg := parseConfig(t, body)
	ctx, cancel := context.WithCancel(t.Context())
	svc, err := service.ListenWithOptions(ctx, cfg, service.Options{
		Version:    "0.6.0-test",
		ConfigPath: "/etc/proxy-selector/config.yaml",
	})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- svc.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("service.Serve error = %v", err)
		}
	})
	sock := svc.ControlSocket()
	if sock == "" {
		t.Fatal("expected control socket to be bound")
	}
	client := control.NewClient(sock, 10*time.Second)
	waitFor(t, "control server ready", func() bool {
		_, err := client.Status(t.Context())
		return err == nil
	})
	return svc, client
}

func TestControlPlaneStatusOutputsNodesProbeAndRefresh(t *testing.T) {
	ss1 := startShadowsocks(t)
	ss2 := startShadowsocks(t)
	probeOrigin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(probeOrigin.Close)

	var feedBody atomic.Value
	feedBody.Store(ss1.link + "\n")
	feed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, feedBody.Load().(string))
	}))
	t.Cleanup(feed.Close)

	var geoData atomic.Value
	geoData.Store(makeTestGeoSiteDAT("BLOCKED", "first-blocked.test"))
	geoSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(geoData.Load().([]byte))
	}))
	t.Cleanup(geoSrv.Close)

	svc, client := runSelectorWithControl(t, fmt.Sprintf(`
geodata:
  geosite: %q
geodata_refresh: 0s
outputs:
  - key: sub
    type: url
    options:
      url: %q
      refresh: 6h
    selection:
      strategy: lowest_latency
      options:
        probe:
          interval: 0s
          udp_dns: ""
          options:
            url: %q
            expected_status: "204"
  - key: drop
    type: blackhole
  - key: local
    type: direct
input_groups:
  - inputs:
      - type: socks5
        options: {listen: '127.0.0.1:0', username: tester, password: secret}
    routers:
      - {type: geosite, options: {groups: [blocked]}, output_key: drop}
      - {type: domain, options: {domains: [via-sub.test]}, output_key: sub}
      - {type: all, output_key: local}
`, geoSrv.URL, feed.URL, probeOrigin.URL))

	// Wait for initial probe round to finish.
	waitFor(t, "initial probe completed", func() bool {
		outs, err := client.Outputs(t.Context())
		if err != nil {
			return false
		}
		for _, o := range outs.Outputs {
			if o.Key == "sub" && o.Rounds >= 1 && o.TCPHealthy == 1 {
				return true
			}
		}
		return false
	})

	// 1. Verify status & secret redaction (no subscription URL or shadowsocks password leaked).
	status, err := client.Status(t.Context())
	if err != nil {
		t.Fatalf("Status error = %v", err)
	}
	if status.Version != "0.6.0-test" || len(status.Inputs) != 1 || len(status.Geodata) != 1 || status.ControlSocket != svc.ControlSocket() {
		t.Fatalf("unexpected Status: %+v", status)
	}
	rawJSON, _ := json.Marshal(status)
	if strings.Contains(string(rawJSON), feed.URL) || strings.Contains(string(rawJSON), "secret") {
		t.Fatalf("control status leaked sensitive config data: %s", string(rawJSON))
	}

	// 2. Verify nodes with --history.
	nodesResp, err := client.Nodes(t.Context(), "sub", true)
	if err != nil || len(nodesResp.Nodes) != 1 {
		t.Fatalf("Nodes(sub) = %+v, %v", nodesResp, err)
	}
	if nodesResp.Nodes[0].TCP == nil || !nodesResp.Nodes[0].TCP.Healthy || len(nodesResp.Nodes[0].TCP.History) == 0 {
		t.Fatalf("expected healthy TCP node with probe history: %+v", nodesResp.Nodes[0])
	}

	// 3. Manual probe --wait advances rounds and stays healthy.
	prevRounds := status.Outputs[0].Rounds
	probeResp, err := client.Probe(t.Context(), "sub", true)
	if err != nil || len(probeResp.Results) != 1 || probeResp.Results[0].Status != "completed" || probeResp.Results[0].Rounds <= prevRounds {
		t.Fatalf("Probe(sub, wait=true) = %+v, %v (prevRounds=%d)", probeResp, err, prevRounds)
	}

	// Probing a non-probed output returns 400.
	if _, err := client.Probe(t.Context(), "local", false); err == nil {
		t.Fatal("expected error probing direct output without strategy")
	}

	// 4. Manual subscription refresh pulls second node immediately.
	feedBody.Store(ss1.link + "\n" + ss2.link + "\n")
	subResp, err := client.RefreshSubscriptions(t.Context(), "sub")
	if err != nil || len(subResp.Results) != 1 || subResp.Results[0].Nodes != 2 || subResp.Results[0].Error != "" {
		t.Fatalf("RefreshSubscriptions(sub) = %+v, %v", subResp, err)
	}
	waitFor(t, "refreshed subscription nodes probed", func() bool {
		resp, err := client.Nodes(t.Context(), "sub", false)
		return err == nil && len(resp.Nodes) == 2 && resp.Nodes[0].TCP.Healthy && resp.Nodes[1].TCP.Healthy
	})

	// 5. Manual geodata refresh atomically swaps rules (even with geodata_refresh: 0s).
	socksAddr := svc.Addrs()[0].String()
	assertClosedWithoutReply(t, socksConnectRequest(t, socksAddr, M.ParseSocksaddr("first-blocked.test:80")))

	geoData.Store(makeTestGeoSiteDAT("BLOCKED", "second-blocked.test"))
	geoResp, err := client.RefreshGeodata(t.Context(), "geosite")
	if err != nil || len(geoResp.Results) != 1 || geoResp.Results[0].Error != "" {
		t.Fatalf("RefreshGeodata(geosite) = %+v, %v", geoResp, err)
	}
	assertClosedWithoutReply(t, socksConnectRequest(t, socksAddr, M.ParseSocksaddr("second-blocked.test:80")))
}

func TestControlPlaneActiveConnectionsListAndForceClose(t *testing.T) {
	echo := listenTCP(t)
	accept(t, echo, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	echoTarget := M.SocksaddrFromNet(echo.Addr()).Unwrap()
	udp := startUDP(t, false, true)

	svc, client := runSelectorWithControl(t, `
outputs:
  - key: local
    type: direct
input_groups:
  - inputs:
      - type: socks5
        options: {listen: '127.0.0.1:0', username: tester, password: secret}
    routers:
      - {type: all, output_key: local}
`)
	socksAddr := svc.Addrs()[0].String()

	// Open two long-lived TCP streams and one UDP flow.
	tcp1 := connectThrough(t, socksAddr, echoTarget)
	exchangeTCP(t, tcp1, "stream-one")
	tcp2 := connectThrough(t, socksAddr, echoTarget)
	exchangeTCP(t, tcp2, "stream-two")
	udpCtrl, udpSock, _ := associate(t, socksAddr)
	defer udpCtrl.Close()
	exchangeUDP(t, udpSock, udp.addr, "udp-active")

	var listed control.ConnectionsResponse
	waitFor(t, "three active connections visible", func() bool {
		var err error
		listed, err = client.Connections(t.Context(), control.ConnectionFilter{})
		return err == nil && listed.Total == 3
	})

	// Filter by protocol=tcp.
	tcpOnly, err := client.Connections(t.Context(), control.ConnectionFilter{Protocol: "tcp", OutputKey: "local"})
	if err != nil || tcpOnly.Total != 2 {
		t.Fatalf("tcp Connections = %+v, %v", tcpOnly, err)
	}
	for _, c := range tcpOnly.Connections {
		if c.UploadBytes < int64(len("stream-one")) || c.DownloadBytes < int64(len("stream-one")) || c.SourceIP != "127.0.0.1" {
			t.Fatalf("unexpected TCP connection stats: %+v", c)
		}
	}

	// Force-close first TCP connection by ID and verify client observes immediate closure.
	closeID := tcpOnly.Connections[0].ID
	closedRes, err := client.CloseConnection(t.Context(), closeID)
	if err != nil || closedRes.Closed != 1 {
		t.Fatalf("CloseConnection(%d) = %+v, %v", closeID, closedRes, err)
	}

	// Force-close all remaining connections.
	closedAll, err := client.CloseConnections(t.Context(), true, control.ConnectionFilter{})
	if err != nil || closedAll.Closed != 2 {
		t.Fatalf("CloseConnections(all) = %+v, %v", closedAll, err)
	}

	// Both TCP client sockets must observe EOF/closed promptly.
	for i, conn := range []net.Conn{tcp1, tcp2} {
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		buf := make([]byte, 16)
		if _, err := conn.Read(buf); err == nil {
			t.Fatalf("tcp%d remained open after force close", i+1)
		}
	}
	waitFor(t, "active connections drop to zero", func() bool {
		resp, err := client.Connections(t.Context(), control.ConnectionFilter{})
		return err == nil && resp.Total == 0
	})
}

func TestControlPlaneDisabledByConfig(t *testing.T) {
	cfg := parseConfig(t, `
control:
  enabled: false
outputs:
  - {key: local, type: direct}
input_groups:
  - inputs: [{type: socks5, options: {listen: '127.0.0.1:0'}}]
    routers: [{type: all, output_key: local}]
`)
	svc, err := service.Listen(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()
	if svc.ControlSocket() != "" {
		t.Fatalf("expected empty ControlSocket when disabled, got %q", svc.ControlSocket())
	}
	if _, err := os.Lstat(cfg.DataDir + "/control.sock"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no control.sock when disabled, stat err = %v", err)
	}
}
