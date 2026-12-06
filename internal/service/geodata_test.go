package service_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
	"google.golang.org/protobuf/encoding/protowire"

	"proxy-selector/internal/config"
	"proxy-selector/internal/routing"
	"proxy-selector/internal/service"
	"proxy-selector/internal/strategy"
)

func TestGeoRulesUseLoadedDataAndKeepDomainForForwarding(t *testing.T) {
	field := func(data []byte, number protowire.Number, value []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(data, number, protowire.BytesType), value)
	}
	domain := field(nil, 2, []byte("blocked.test"))
	domain = protowire.AppendVarint(protowire.AppendTag(domain, 1, protowire.VarintType), 3)
	site := field(field(nil, 1, []byte("BLOCKED")), 2, domain)
	cidr := field(nil, 1, []byte{127, 0, 0, 0})
	cidr = protowire.AppendVarint(protowire.AppendTag(cidr, 2, protowire.VarintType), 8)
	ip := field(field(nil, 1, []byte("LOOP")), 2, cidr)
	datasets := map[string][]byte{"/sites": field(nil, 1, site), "/ips": field(nil, 1, ip)}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		data, found := datasets[req.URL.Path]
		if !found {
			http.NotFound(w, req)
			return
		}
		_, _ = w.Write(data)
	}))
	t.Cleanup(server.Close)
	relay, requests := recordingRelay(t, directFixtureRoute)
	cfg := parseConfig(t, fmt.Sprintf(`
geodata:
  geosite: %q
  geoip: %q
outputs:
  - {key: drop, type: blackhole}
  - {key: local, type: direct}
  - {key: relay, type: socks5, options: {server: %q}}
input_groups:
  - inputs: [{type: socks5, options: {listen: '127.0.0.1:0', username: tester, password: secret}}]
    routers:
      - type: and
        options:
          conditions:
            - {type: protocol, options: {protocols: [tcp]}}
            - {type: geosite, options: {groups: [blocked]}}
        output_key: drop
      - type: and
        options:
          conditions:
            - {type: domain, options: {domains: [localhost]}}
            - {type: geoip, options: {codes: [loop]}}
        output_key: relay
      - {type: all, output_key: local}
`, server.URL+"/sites", server.URL+"/ips", relay))
	addresses, _ := runSelector(t, cfg)
	socks := addresses[0].String()
	assertClosedWithoutReply(t, socksConnectRequest(t, socks, M.ParseSocksaddr("blocked.test:80")))

	echo := listenTCP(t)
	accept(t, echo, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	target := M.ParseSocksaddrHostPort("localhost", uint16(echo.Addr().(*net.TCPAddr).Port))
	exchangeTCP(t, connectThrough(t, socks, target), "GeoIP-routed stream")
	requireRelayRequest(t, requests, strategy.TCP, target)
}

func makeTestGeoSiteDAT(group, fullDomain string) []byte {
	field := func(data []byte, number protowire.Number, value []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(data, number, protowire.BytesType), value)
	}
	domain := field(nil, 2, []byte(fullDomain))
	domain = protowire.AppendVarint(protowire.AppendTag(domain, 1, protowire.VarintType), 3)
	site := field(field(nil, 1, []byte(group)), 2, domain)
	return field(nil, 1, site)
}

func TestGeodataOutputKeyDownloadsAndRefreshesThroughProxy(t *testing.T) {
	var body atomic.Pointer[[]byte]
	initial := makeTestGeoSiteDAT("BLOCKED", "first.blocked.test")
	updated := makeTestGeoSiteDAT("BLOCKED", "second.blocked.test")
	body.Store(&initial)

	geoServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(*body.Load())
	}))
	t.Cleanup(geoServer.Close)
	_, geoPort, err := net.SplitHostPort(strings.TrimPrefix(geoServer.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	geoURL := "http://localhost:" + geoPort + "/geosite.dat"
	geoTarget := M.ParseSocksaddr("localhost:" + geoPort)

	// Dedicated proxy used ONLY by geodata.output_key (not by any input_group router).
	geoRelay, geoRequests := recordingRelay(t, directFixtureRoute)
	cfg := parseConfig(t, fmt.Sprintf(`
geodata_refresh: 40ms
geodata:
  geosite: %q
  output_key: geo_proxy
outputs:
  - {key: geo_proxy, type: socks5, options: {server: %q}}
  - {key: drop, type: blackhole}
  - {key: local, type: direct}
input_groups:
  - inputs: [{type: socks5, options: {listen: '127.0.0.1:0', username: tester, password: secret}}]
    routers:
      - {type: geosite, options: {groups: [blocked]}, output_key: drop}
      - {type: all, output_key: local}
`, geoURL, geoRelay))

	addresses, stop := runSelector(t, cfg)
	socks := addresses[0].String()
	// Initial download must have gone through geo_proxy with hostname preserved.
	requireRelayRequest(t, geoRequests, strategy.TCP, geoTarget)
	assertClosedWithoutReply(t, socksConnectRequest(t, socks, M.ParseSocksaddr("first.blocked.test:80")))

	// Background refresh must also go through geo_proxy.
	body.Store(&updated)
	requireRelayRequest(t, geoRequests, strategy.TCP, geoTarget)
	waitFor(t, "refreshed geosite rule", func() bool {
		conn := socksConnectRequest(t, socks, M.ParseSocksaddr("second.blocked.test:80"))
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		var b [1]byte
		n, err := conn.Read(b[:])
		var timeout net.Error
		return n == 0 && err != nil && (!errors.As(err, &timeout) || !timeout.Timeout())
	})
	stop()
}

func TestGeodataOutputKeyWaitsForSelectionAndRespectsFailures(t *testing.T) {
	geoDAT := makeTestGeoSiteDAT("BLOCKED", "blocked.test")
	var directHits atomic.Int32
	geoServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		directHits.Add(1)
		_, _ = w.Write(geoDAT)
	}))
	t.Cleanup(geoServer.Close)
	probeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(probeServer.Close)
	dns := startUDP(t, true, true)

	t.Run("waits for selection probe on cold start", func(t *testing.T) {
		relay, relayRequests := recordingRelay(t, directFixtureRoute)
		cfg := parseConfig(t, fmt.Sprintf(`
geodata:
  geosite: %q
  output_key: selected_proxy
outputs:
  - {key: local, type: direct}
  - {key: drop, type: blackhole}
  - {key: raw_proxy, type: socks5, options: {server: %q}}
  - key: selected_proxy
    type: virtual
    options: {output_key: [raw_proxy]}
    selection:
      strategy: lowest_latency
      options: {probe: {type: http, interval: 1h, timeout: 1s, udp_dns: %q, options: {url: %q}}}
input_groups:
  - inputs: [{type: socks5, options: {listen: '127.0.0.1:0', username: tester, password: secret}}]
    routers:
      - {type: geosite, options: {groups: [blocked]}, output_key: drop}
      - {type: all, output_key: local}
`, geoServer.URL+"/geosite.dat", relay, dns.addr.String(), probeServer.URL))

		addresses, _ := runSelector(t, cfg)
		geoTarget := M.ParseSocksaddr(strings.TrimPrefix(geoServer.URL, "http://"))
		requireRelayRequest(t, relayRequests, strategy.TCP, geoTarget)
		assertClosedWithoutReply(t, socksConnectRequest(t, addresses[0].String(), M.ParseSocksaddr("blocked.test:80")))
	})

	t.Run("fails fast without falling back to direct when probed proxy is unhealthy", func(t *testing.T) {
		directHits.Store(0)
		deadRelay, _ := recordingRelay(t, func(routing.Request) (strategy.Selection, error) {
			return strategy.Selection{}, errors.New("fixture proxy unavailable")
		})
		cfg := parseConfig(t, fmt.Sprintf(`
geodata:
  geosite: %q
  output_key: dead_proxy
outputs:
  - {key: local, type: direct}
  - {key: drop, type: blackhole}
  - key: dead_proxy
    type: socks5
    options: {server: %q}
    selection:
      strategy: failover
      options: {probe: {type: http, interval: 1h, timeout: 150ms, udp_dns: %q, options: {url: %q}}}
input_groups:
  - inputs: [{type: socks5, options: {listen: '127.0.0.1:0', username: tester, password: secret}}]
    routers:
      - {type: geosite, options: {groups: [blocked]}, output_key: drop}
      - {type: all, output_key: local}
`, geoServer.URL+"/geosite.dat", deadRelay, dns.addr.String(), probeServer.URL))

		running, err := service.Listen(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		err = running.Serve(ctx)
		if err == nil || !strings.Contains(err.Error(), "load geodata.geosite") {
			t.Fatalf("Serve error = %v, want geodata load failure", err)
		}
		if directHits.Load() != 0 {
			t.Fatalf("geodata server received %d direct hits when proxy failed, want 0", directHits.Load())
		}
	})

	t.Run("starts from valid cache even when geodata output_key is down", func(t *testing.T) {
		dataDir := t.TempDir()
		goodRelay, _ := recordingRelay(t, directFixtureRoute)
		cfgText := func(proxy string) string {
			return fmt.Sprintf(`
data: %q
geodata_refresh: 0s
geodata:
  geosite: %q
  output_key: geo_proxy
outputs:
  - {key: local, type: direct}
  - {key: drop, type: blackhole}
  - {key: geo_proxy, type: socks5, options: {server: %q}}
input_groups:
  - inputs: [{type: socks5, options: {listen: '127.0.0.1:0', username: tester, password: secret}}]
    routers:
      - {type: geosite, options: {groups: [blocked]}, output_key: drop}
      - {type: all, output_key: local}
`, dataDir, geoServer.URL+"/geosite.dat", proxy)
		}
		firstCfg, err := config.Parse([]byte(cfgText(goodRelay)))
		if err != nil {
			t.Fatal(err)
		}
		addresses, stop := runSelector(t, firstCfg)
		assertClosedWithoutReply(t, socksConnectRequest(t, addresses[0].String(), M.ParseSocksaddr("blocked.test:80")))
		stop()

		deadRelay, _ := recordingRelay(t, func(routing.Request) (strategy.Selection, error) {
			return strategy.Selection{}, errors.New("offline")
		})
		secondCfg, err := config.Parse([]byte(cfgText(deadRelay)))
		if err != nil {
			t.Fatal(err)
		}
		addresses, _ = runSelector(t, secondCfg)
		assertClosedWithoutReply(t, socksConnectRequest(t, addresses[0].String(), M.ParseSocksaddr("blocked.test:80")))
	})
}
