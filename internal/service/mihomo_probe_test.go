package service_test

import (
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

	"proxy-selector/internal/routing"
	"proxy-selector/internal/strategy"
)

func TestMaxFailedTimesForcesReprobeAndFailover(t *testing.T) {
	var primaryDown atomic.Bool
	primary, primaryRequests := recordingRelay(t, func(req routing.Request) (strategy.Selection, error) {
		if primaryDown.Load() {
			return strategy.Selection{}, errors.New("primary relay down")
		}
		return directFixtureRoute(req)
	})
	backup, backupRequests := recordingRelay(t, directFixtureRoute)

	probe := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(probe.Close)

	cfg := parseConfig(t, fmt.Sprintf(`
outputs:
  - {key: primary, type: socks5, options: {name: primary, server: %q}}
  - {key: backup, type: socks5, options: {name: backup, server: %q}}
  - key: auto
    type: virtual
    options: {output_key: [primary, backup]}
    selection:
      strategy: failover
      options:
        probe:
          type: http
          interval: 1h
          timeout: 500ms
          udp_dns: ''
          max_failed_times: 2
          options:
            url: %q
            method: head
            expected_status: 204
            unified_delay: true
input_groups:
  - inputs: [{type: socks5, options: {listen: '127.0.0.1:0', username: tester, password: secret}}]
    routers: [{type: all, output_key: auto}]
`, primary, backup, probe.URL))

	addresses, _ := runSelector(t, cfg)
	autoStage := cfg.Outputs[2].Selection.Stage
	waitFor(t, "both relays healthy", func() bool {
		return len(autoStage.Select(strategy.Request{Protocol: strategy.TCP, ReadOnly: true}).Candidates) == 2
	})
	// Drain initial probe requests.
	for len(primaryRequests) > 0 {
		<-primaryRequests
	}
	for len(backupRequests) > 0 {
		<-backupRequests
	}

	echo := listenTCP(t)
	accept(t, echo, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	target := M.SocksaddrFromNet(echo.Addr()).Unwrap()
	socks := addresses[0].String()

	// Normal request uses primary.
	exchangeTCP(t, connectThrough(t, socks, target), "via primary")
	requireRelayRequest(t, primaryRequests, strategy.TCP, target)

	// Break primary: first 2 requests fail on primary and fall back to backup;
	// the 2nd failure hits max_failed_times=2 and triggers an immediate forced probe (despite interval=1h).
	primaryDown.Store(true)
	exchangeTCP(t, connectThrough(t, socks, target), "failover 1")
	requireRelayRequest(t, primaryRequests, strategy.TCP, target)
	requireRelayRequest(t, backupRequests, strategy.TCP, target)

	exchangeTCP(t, connectThrough(t, socks, target), "failover 2")
	requireRelayRequest(t, primaryRequests, strategy.TCP, target)
	requireRelayRequest(t, backupRequests, strategy.TCP, target)

	// Forced probe marks primary unhealthy so auto selects backup first directly.
	waitForRoute(t, autoStage, strategy.TCP, "backup")
	for len(primaryRequests) > 0 {
		<-primaryRequests
	}
	exchangeTCP(t, connectThrough(t, socks, target), "direct backup")
	requireRelayRequest(t, backupRequests, strategy.TCP, target)
	if len(primaryRequests) != 0 {
		t.Fatal("primary was still attempted after forced probe marked it unhealthy")
	}
}

func TestDetourMaxFailedTimesTriggersPrefixReprobe(t *testing.T) {
	var firstDown atomic.Bool
	first, _ := recordingRelay(t, func(req routing.Request) (strategy.Selection, error) {
		if firstDown.Load() {
			return strategy.Selection{}, errors.New("first prefix down")
		}
		return directFixtureRoute(req)
	})
	second, secondRequests := recordingRelay(t, directFixtureRoute)
	exit, _ := recordingRelay(t, directFixtureRoute)

	probe := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(probe.Close)

	cfg := parseConfig(t, fmt.Sprintf(`
outputs:
  - {key: first, type: socks5, options: {name: first, server: %q}}
  - {key: second, type: socks5, options: {name: second, server: %q}}
  - key: prefix
    type: virtual
    options: {output_key: [first, second]}
    selection:
      strategy: failover
      options:
        probe:
          type: http
          interval: 1h
          timeout: 500ms
          udp_dns: ''
          max_failed_times: 2
          options:
            url: %q
  - {key: exit, type: socks5, detour: prefix, options: {name: exit, server: %q}}
input_groups:
  - inputs: [{type: socks5, options: {listen: '127.0.0.1:0', username: tester, password: secret}}]
    routers: [{type: all, output_key: exit}]
`, first, second, probe.URL, exit))

	addresses, _ := runSelector(t, cfg)
	prefixStage := cfg.Outputs[2].Selection.Stage
	waitFor(t, "both detour prefixes healthy", func() bool {
		return len(prefixStage.Select(strategy.Request{Protocol: strategy.TCP, ReadOnly: true}).Candidates) == 2
	})

	echo := listenTCP(t)
	accept(t, echo, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	target := M.SocksaddrFromNet(echo.Addr()).Unwrap()
	socks := addresses[0].String()

	firstDown.Store(true)
	for range 2 {
		exchangeTCP(t, connectThrough(t, socks, target), "detour fallback")
		requireRelayRequest(t, secondRequests, strategy.TCP, M.ParseSocksaddr(exit))
	}
	waitForRoute(t, prefixStage, strategy.TCP, "second")
}

func TestGeodataOutputKeyWakesLazySelectionOnColdStart(t *testing.T) {
	geoDAT := makeTestGeoSiteDAT("BLOCKED", "lazy.blocked.test")
	geoServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(geoDAT)
	}))
	t.Cleanup(geoServer.Close)
	probeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(probeServer.Close)

	relay, relayRequests := recordingRelay(t, directFixtureRoute)
	cfg := parseConfig(t, fmt.Sprintf(`
geodata:
  geosite: %q
  output_key: lazy_geo
outputs:
  - {key: local, type: direct}
  - {key: drop, type: blackhole}
  - key: lazy_geo
    type: socks5
    options: {server: %q}
    selection:
      strategy: lowest_latency
      options:
        probe:
          type: http
          interval: 1h
          timeout: 1s
          udp_dns: ''
          lazy: true
          options:
            url: %q
input_groups:
  - inputs: [{type: socks5, options: {listen: '127.0.0.1:0', username: tester, password: secret}}]
    routers:
      - {type: geosite, options: {groups: [blocked]}, output_key: drop}
      - {type: all, output_key: local}
`, geoServer.URL+"/geosite.dat", relay, probeServer.URL))

	addresses, _ := runSelector(t, cfg)
	geoTarget := M.ParseSocksaddr(strings.TrimPrefix(geoServer.URL, "http://"))
	requireRelayRequest(t, relayRequests, strategy.TCP, geoTarget)
	assertClosedWithoutReply(t, socksConnectRequest(t, addresses[0].String(), M.ParseSocksaddr("lazy.blocked.test:80")))
	// Ensure probe settled quickly without stalling.
	time.Sleep(10 * time.Millisecond)
}
