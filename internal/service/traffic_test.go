package service_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/control"
	"proxy-selector/internal/service"
)

func TestTrafficStatsEndToEndPersistenceAndControlAPI(t *testing.T) {
	echoTCP := listenTCP(t)
	accept(t, echoTCP, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	tcpPort := uint16(echoTCP.Addr().(*net.TCPAddr).Port)
	ipTCPTarget := M.SocksaddrFromNet(echoTCP.Addr()).Unwrap()
	domainTCPTarget := M.Socksaddr{Fqdn: "localhost", Port: tcpPort}

	udp := startUDP(t, false, true)
	ss := startShadowsocks(t)

	dbPath := filepath.Join(t.TempDir(), "traffic.db")
	cfgYAML := fmt.Sprintf(`
traffic_stats:
  enabled: true
  database: %q
  retention_days: 30
  flush_interval: 1h
outputs:
  - key: proxy_out
    type: url
    options:
      url: %q
  - key: direct_out
    type: direct
input_groups:
  - inputs:
      - type: socks5
        options: {listen: '127.0.0.1:0', username: tester, password: secret}
    routers:
      - {type: domain, options: {domains: [localhost]}, output_key: proxy_out}
      - {type: all, output_key: direct_out}
`, dbPath, startStaticFeed(t, ss.link+"\n"))

	// First service run: send TCP (domain -> proxy_out), TCP (literal IP -> direct_out), and UDP (literal IP -> direct_out).
	ctx1, cancel1 := context.WithCancel(t.Context())
	cfg1 := parseConfig(t, cfgYAML)
	svc1, err := service.ListenWithOptions(ctx1, cfg1, service.Options{Version: "0.7.1-test"})
	if err != nil {
		cancel1()
		t.Fatal(err)
	}
	done1 := make(chan error, 1)
	go func() { done1 <- svc1.Serve(ctx1) }()

	client1 := control.NewClient(svc1.ControlSocket(), 10*time.Second)
	waitFor(t, "control server ready", func() bool {
		_, err := client1.Status(t.Context())
		return err == nil
	})

	status, err := client1.Status(t.Context())
	if err != nil {
		t.Fatalf("Status error = %v", err)
	}
	if status.TrafficStats == nil || !status.TrafficStats.Enabled || status.TrafficStats.Database != dbPath || status.TrafficStats.RetentionDays != 30 {
		t.Fatalf("unexpected Status.TrafficStats: %+v", status.TrafficStats)
	}

	socksAddr := svc1.Addrs()[0].String()

	// 1. Domain TCP via proxy_out.
	cDomain := connectThrough(t, socksAddr, domainTCPTarget)
	exchangeTCP(t, cDomain, "hello-domain-traffic")
	_ = cDomain.Close()

	// 2. Literal IP TCP via direct_out.
	cIP := connectThrough(t, socksAddr, ipTCPTarget)
	exchangeTCP(t, cIP, "hello-ip-tcp")
	_ = cIP.Close()

	// 3. Literal IP UDP via direct_out.
	udpCtrl, udpSock, _ := associate(t, socksAddr)
	exchangeUDP(t, udpSock, udp.addr, "udp-payload-123")
	_ = udpCtrl.Close()

	// Wait until all active connections drain so close stats are finalized, then query via control API.
	waitFor(t, "all connections closed", func() bool {
		resp, err := client1.Connections(t.Context(), control.ConnectionFilter{})
		return err == nil && resp.Total == 0
	})

	domResp, err := client1.TrafficDomains(t.Context(), control.TrafficDomainsQuery{
		ByOutput: true,
		Limit:    50,
	})
	if err != nil {
		t.Fatalf("TrafficDomains error = %v", err)
	}
	if len(domResp.Entries) != 2 || domResp.Summary.TotalEntries != 2 {
		t.Fatalf("expected 2 entries (localhost/proxy_out and 127.0.0.1/direct_out), got %+v", domResp)
	}

	byKey := make(map[string]control.DomainTrafficEntry, len(domResp.Entries))
	for _, e := range domResp.Entries {
		byKey[e.Domain+"|"+e.OutputKey] = e
	}
	locEntry, ok := byKey["localhost|proxy_out"]
	if !ok || locEntry.IsIP || locEntry.Connections != 1 || locEntry.UploadBytes < int64(len("hello-domain-traffic")) || locEntry.DownloadBytes < int64(len("hello-domain-traffic")) {
		t.Fatalf("unexpected localhost|proxy_out entry: %+v (ok=%v)", locEntry, ok)
	}
	ipEntry, ok := byKey["127.0.0.1|direct_out"]
	wantIPBytes := int64(len("hello-ip-tcp") + len("udp-payload-123"))
	if !ok || !ipEntry.IsIP || ipEntry.Connections != 2 || ipEntry.UploadBytes < wantIPBytes || ipEntry.DownloadBytes < wantIPBytes {
		t.Fatalf("unexpected 127.0.0.1|direct_out entry: %+v (ok=%v)", ipEntry, ok)
	}

	// Verify buckets endpoint returns current hour bucket.
	bktResp, err := client1.TrafficBuckets(t.Context(), control.TrafficBucketsQuery{Granularity: "hour"})
	if err != nil || len(bktResp.Buckets) != 1 || bktResp.Summary.Connections != 3 {
		t.Fatalf("TrafficBuckets = %+v, %v", bktResp, err)
	}

	// Shut down first service cleanly and start a second service pointing at the same SQLite DB.
	cancel1()
	if err := <-done1; err != nil {
		t.Fatalf("first service Serve error = %v", err)
	}

	svc2, client2 := runSelectorWithControl(t, cfgYAML)
	_ = svc2

	afterRestart, err := client2.TrafficDomains(t.Context(), control.TrafficDomainsQuery{
		ByOutput: true,
		Limit:    50,
	})
	if err != nil {
		t.Fatalf("TrafficDomains after restart error = %v", err)
	}
	if afterRestart.Summary.TotalBytes != domResp.Summary.TotalBytes || afterRestart.Summary.Connections != 3 {
		t.Fatalf("persisted traffic mismatch after restart: got %+v, want %+v", afterRestart.Summary, domResp.Summary)
	}

	// Verify targeted delete removes only localhost rows.
	delResp, err := client2.DeleteTraffic(t.Context(), control.TrafficDeleteFilter{Domain: "localhost"})
	if err != nil || delResp.DeletedRows != 1 {
		t.Fatalf("DeleteTraffic(localhost) = %+v, %v", delResp, err)
	}
	remaining, err := client2.TrafficDomains(t.Context(), control.TrafficDomainsQuery{ByOutput: true, Limit: 50})
	if err != nil || len(remaining.Entries) != 1 || remaining.Entries[0].Domain != "127.0.0.1" {
		t.Fatalf("remaining entries after delete = %+v, %v", remaining, err)
	}
}

func TestTrafficStatsDisabledByDefault(t *testing.T) {
	svc, client := runSelectorWithControl(t, `
outputs:
  - key: local
    type: direct
input_groups:
  - inputs:
      - type: socks5
        options: {listen: '127.0.0.1:0'}
    routers:
      - {type: all, output_key: local}
`)
	status, err := client.Status(t.Context())
	if err != nil {
		t.Fatalf("Status error = %v", err)
	}
	if status.TrafficStats != nil {
		t.Fatalf("expected TrafficStats nil when disabled, got %+v", status.TrafficStats)
	}
	if _, err := client.TrafficDomains(t.Context(), control.TrafficDomainsQuery{Limit: 10}); err == nil {
		t.Fatal("expected error querying traffic when disabled")
	} else if apiErr, ok := err.(*control.APIError); !ok || apiErr.StatusCode != 503 {
		t.Fatalf("TrafficDomains disabled err = %T %v, want APIError 503", err, err)
	}
	dbPath := filepath.Join(filepath.Dir(svc.ControlSocket()), "traffic.db")
	if _, err := os.Lstat(dbPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no traffic.db created when disabled, stat err = %v", err)
	}
}

func startStaticFeed(t *testing.T, body string) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				buf := make([]byte, 1024)
				_, _ = c.Read(buf)
				resp := fmt.Sprintf("HTTP/1.1 200 OK\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s", len(body), body)
				_, _ = io.WriteString(c, resp)
			}(conn)
		}
	}()
	return "http://" + ln.Addr().String() + "/nodes"
}
