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

	"proxy-selector/internal/forward"
	"proxy-selector/internal/routing"
	"proxy-selector/internal/socks5"
	"proxy-selector/internal/strategy"
)

const detourSOCKS5 = `
input_groups:
  - inputs: [{type: socks5, options: {listen: '127.0.0.1:0', username: tester, password: secret}}]
    routers: [{type: all, output_key: exit}]
`

func TestSOCKS5DetoursTCPAndUDP(t *testing.T) {
	for _, hops := range []int{2, 3} {
		t.Run(fmt.Sprintf("%d hops", hops), func(t *testing.T) {
			var outputs strings.Builder
			outputs.WriteString("outputs:\n")
			servers := make([]string, hops)
			requests := make([]<-chan routing.Request, hops)
			for i := range hops {
				servers[i], requests[i] = recordingRelay(t, directFixtureRoute)
				key := fmt.Sprintf("hop%d", i)
				if i == hops-1 {
					key = "exit"
				}
				fmt.Fprintf(&outputs, "  - key: %s\n    type: socks5\n    options: {server: %q}\n", key, servers[i])
				if i != 0 {
					fmt.Fprintf(&outputs, "    detour: hop%d\n", i-1)
				}
			}
			cfg := parseConfig(t, outputs.String()+detourSOCKS5)
			addresses, _ := runSelector(t, cfg)
			socks := addresses[0].String()
			echo := listenTCP(t)
			accept(t, echo, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
			target := M.SocksaddrFromNet(echo.Addr()).Unwrap()
			exchangeTCP(t, connectThrough(t, socks, target), "chained stream")
			for i := range hops - 1 {
				requireRelayRequest(t, requests[i], strategy.TCP, M.ParseSocksaddr(servers[i+1]))
			}
			requireRelayRequest(t, requests[hops-1], strategy.TCP, target)

			udp := startUDP(t, false, true)
			_, socket, _ := associate(t, socks)
			exchangeUDP(t, socket, udp.addr, "chained datagram")
			exchangeUDP(t, socket, udp.addr, "same association")
			for i := range hops - 1 {
				next := M.ParseSocksaddr(servers[i+1])
				requireRelayRequest(t, requests[i], strategy.TCP, next)
				next.Port = 0 // UDP ASSOCIATE chooses the relay port.
				requireRelayRequest(t, requests[i], strategy.UDP, next)
			}
			requireRelayRequest(t, requests[hops-1], strategy.UDP, udp.addr)
		})
	}
}

func TestDirectInDetourVirtualOutput(t *testing.T) {
	server, requests := recordingRelay(t, directFixtureRoute)
	cfg := parseConfig(t, fmt.Sprintf(`
outputs:
  - {key: local, type: direct}
  - {key: relay, type: virtual, options: {output_key: [local]}}
  - {key: exit, type: socks5, detour: relay, options: {server: %q}}
`, server)+detourSOCKS5)
	addresses, _ := runSelector(t, cfg)
	udp := startUDP(t, false, true)
	_, socket, _ := associate(t, addresses[0].String())
	exchangeUDP(t, socket, udp.addr, "direct predecessor")
	requireRelayRequest(t, requests, strategy.UDP, udp.addr)
}

func TestDetourTriesPrefixesBeforeChangingExit(t *testing.T) {
	var disableSecond atomic.Bool
	unavailable := errors.New("fixture relay unavailable")
	first, firstRequests := recordingRelay(t, func(routing.Request) (strategy.Selection, error) {
		return strategy.Selection{}, unavailable
	})
	second, secondRequests := recordingRelay(t, func(request routing.Request) (strategy.Selection, error) {
		if disableSecond.Load() {
			return strategy.Selection{}, unavailable
		}
		return directFixtureRoute(request)
	})
	chained, chainedRequests := recordingRelay(t, directFixtureRoute)
	backup, backupRequests := recordingRelay(t, directFixtureRoute)
	cfg := parseConfig(t, fmt.Sprintf(`
outputs:
  - {key: first, type: socks5, options: {server: %q}}
  - {key: second, type: socks5, options: {server: %q}}
  - {key: prefix, type: virtual, options: {output_key: [first, second]}}
  - {key: chained, type: socks5, detour: prefix, options: {server: %q}}
  - {key: backup, type: socks5, options: {server: %q}}
  - {key: exit, type: virtual, options: {output_key: [chained, backup]}}
`, first, second, chained, backup)+detourSOCKS5+`
  - inputs: [{type: socks5, options: {listen: '127.0.0.1:0', username: tester, password: secret}}]
    routers: [{type: all, output_key: chained}]
`)
	addresses, _ := runSelector(t, cfg)
	echo := listenTCP(t)
	accept(t, echo, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	target := M.SocksaddrFromNet(echo.Addr()).Unwrap()
	next := M.ParseSocksaddr(chained)
	exchangeTCP(t, connectThrough(t, addresses[0].String(), target), "second prefix")
	requireRelayRequest(t, firstRequests, strategy.TCP, next)
	requireRelayRequest(t, secondRequests, strategy.TCP, next)
	requireRelayRequest(t, chainedRequests, strategy.TCP, target)
	if len(backupRequests) != 0 {
		t.Fatal("backup exit was used while the chained exit was reachable")
	}

	disableSecond.Store(true)
	exchangeTCP(t, connectThrough(t, addresses[0].String(), target), "backup exit")
	requireRelayRequest(t, firstRequests, strategy.TCP, next)
	requireRelayRequest(t, secondRequests, strategy.TCP, next)
	requireRelayRequest(t, backupRequests, strategy.TCP, target)

	client := socksConnectRequest(t, addresses[1].String(), target)
	var reply [3]byte
	if _, err := io.ReadFull(client, reply[:]); err != nil || reply != [3]byte{5, 1, 0} {
		t.Fatalf("SOCKS5 reply = %x, %v, want failure after all prefixes fail", reply, err)
	}
	requireRelayRequest(t, firstRequests, strategy.TCP, next)
	requireRelayRequest(t, secondRequests, strategy.TCP, next)
	if len(chainedRequests) != 0 {
		t.Fatal("failed detour dialed the chained exit directly")
	}
}

func TestDetourUDPTransportMatchesExitProtocol(t *testing.T) {
	for _, name := range []string{"vless", "vmess", "shadowsocks"} {
		t.Run(name, func(t *testing.T) {
			want := strategy.TCP
			if name == "shadowsocks" {
				want = strategy.UDP
			}
			prefix, requests := recordingRelay(t, func(request routing.Request) (strategy.Selection, error) {
				if request.Protocol != want {
					return strategy.Selection{}, forward.ErrBlackhole
				}
				return directFixtureRoute(request)
			})
			var exit string
			switch name {
			case "vmess":
				server, options := startVMessRelay(t, true)
				exit = fmt.Sprintf(`  - key: exit
    type: vmess
    detour: relay
    options:
      server: %q
      uuid: %q
%s`, server, testVMessID, options)
			case "vless", "shadowsocks":
				var peer upstreamFixture
				if name == "vless" {
					peer = startVLESS(t)
				} else {
					peer = startShadowsocks(t)
				}
				feed := serveTestSubscription(t, peer.link)
				exit = fmt.Sprintf("  - {key: exit, type: url, detour: relay, options: {url: %q}}\n", feed.URL)
			}
			outputs := fmt.Sprintf("outputs:\n  - {key: relay, type: socks5, options: {server: %q}}\n", prefix)
			cfg := parseConfig(t, outputs+exit+detourSOCKS5)
			addresses, _ := runSelector(t, cfg)
			udp := startUDP(t, false, true)
			_, socket, _ := associate(t, addresses[0].String())
			exchangeUDP(t, socket, udp.addr, "detoured "+name+" datagram")
			requireRelayRequest(t, requests, want, M.ParseSocksaddr("127.0.0.1:0"))
		})
	}
}

func TestDetourReprobesAfterPrefixRefresh(t *testing.T) {
	first, firstRequests := recordingRelay(t, directFixtureRoute)
	second, secondRequests := recordingRelay(t, directFixtureRoute)
	exit, _ := recordingRelay(t, directFixtureRoute)
	dns := startUDP(t, true, true)
	probe := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(probe.Close)
	var body atomic.Value
	body.Store("socks5://" + first + "#first")
	feed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, body.Load().(string))
	}))
	t.Cleanup(feed.Close)
	cfg := parseConfig(t, fmt.Sprintf(`
outputs:
  - key: prefix
    type: url
    options: {url: %q, refresh: 100ms}
    selection:
      strategy: failover
      options: &checks {probe: {type: http, interval: 1h, timeout: 1s, udp_dns: %q, options: {url: %q}}}
  - key: exit
    type: socks5
    detour: prefix
    options: {server: %q, name: exit}
    selection: {strategy: failover, options: *checks}
`, feed.URL, dns.addr.String(), probe.URL, exit)+detourSOCKS5)
	addresses, _ := runSelector(t, cfg)
	stage := cfg.Outputs[1].Selection.Stage
	waitForRoute(t, stage, strategy.TCP, "exit")
	waitForRoute(t, stage, strategy.UDP, "exit")
	next := M.ParseSocksaddr(exit)
	requireRelayRequest(t, firstRequests, strategy.TCP, next)

	echo := listenTCP(t)
	accept(t, echo, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	target := M.SocksaddrFromNet(echo.Addr()).Unwrap()
	socks := addresses[0].String()
	old := connectThrough(t, socks, target)
	exchangeTCP(t, old, "before prefix refresh")
	udp := startUDP(t, false, true)
	_, oldUDP, _ := associate(t, socks)
	exchangeUDP(t, oldUDP, udp.addr, "before prefix refresh")

	body.Store("socks5://" + second + "#second")
	waitForRoute(t, cfg.Outputs[0].Selection.Stage, strategy.TCP, "second")
	requireRelayRequest(t, secondRequests, strategy.TCP, next)
	waitForRoute(t, stage, strategy.TCP, "exit")
	waitForRoute(t, stage, strategy.UDP, "exit")

	exchangeTCP(t, old, "existing stream after prefix refresh")
	exchangeUDP(t, oldUDP, udp.addr, "existing datagram path after prefix refresh")
	exchangeTCP(t, connectThrough(t, socks, target), "new stream after prefix refresh")
	_, socket, _ := associate(t, socks)
	exchangeUDP(t, socket, udp.addr, "new datagram path after prefix refresh")
	requireRelayRequest(t, secondRequests, strategy.TCP, next)
}

func TestMultiHopDetourDoesNotStarveUpstreamRoundRobin(t *testing.T) {
	r1, r1Requests := recordingRelay(t, directFixtureRoute)
	r2, r2Requests := recordingRelay(t, directFixtureRoute)
	m1, _ := recordingRelay(t, directFixtureRoute)
	m2, _ := recordingRelay(t, directFixtureRoute)
	exit, _ := recordingRelay(t, directFixtureRoute)
	_, m1Port, err := net.SplitHostPort(m1)
	if err != nil {
		t.Fatal(err)
	}
	_, m2Port, err := net.SplitHostPort(m2)
	if err != nil {
		t.Fatal(err)
	}
	dns := startUDP(t, true, true)
	probe := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(probe.Close)

	// Give m1 and m2 distinct Host strings ("127.0.0.1" vs "localhost") so
	// eager planning would evaluate relay twice per request and starve r2.
	cfg := parseConfig(t, fmt.Sprintf(`
outputs:
  - {key: r1, type: socks5, options: {server: %q, name: r1}}
  - {key: r2, type: socks5, options: {server: %q, name: r2}}
  - key: relay
    type: virtual
    options: {output_key: [r1, r2]}
    selection:
      strategy: round_robin
      options: {batch_size: 1, probe: {type: http, interval: 1h, timeout: 1s, udp_dns: %q, options: {url: %q}}}
  - {key: m1, type: socks5, detour: relay, options: {server: %q}}
  - {key: m2, type: socks5, detour: relay, options: {server: %q}}
  - {key: mid, type: virtual, options: {output_key: [m1, m2]}}
  - {key: exit, type: socks5, detour: mid, options: {server: %q}}
`, r1, r2, dns.addr.String(), probe.URL, "127.0.0.1:"+m1Port, "localhost:"+m2Port, exit)+detourSOCKS5)

	addresses, _ := runSelector(t, cfg)
	relayStage := cfg.Outputs[2].Selection.Stage
	waitFor(t, "both relay nodes healthy", func() bool {
		return len(relayStage.Select(strategy.Request{Protocol: strategy.TCP, ReadOnly: true}).Candidates) == 2
	})
	// Drain probe requests before checking application routing.
	for len(r1Requests) > 0 {
		<-r1Requests
	}
	for len(r2Requests) > 0 {
		<-r2Requests
	}

	echo := listenTCP(t)
	accept(t, echo, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })
	target := M.SocksaddrFromNet(echo.Addr()).Unwrap()
	m1Addr := M.ParseSocksaddr("127.0.0.1:" + m1Port)

	for i := range 4 {
		exchangeTCP(t, connectThrough(t, addresses[0].String(), target), fmt.Sprintf("hop-%d", i))
	}
	for range 2 {
		requireRelayRequest(t, r1Requests, strategy.TCP, m1Addr)
		requireRelayRequest(t, r2Requests, strategy.TCP, m1Addr)
	}
}

func recordingRelay(t *testing.T, selectOutput func(routing.Request) (strategy.Selection, error)) (string, <-chan routing.Request) {
	t.Helper()
	requests := make(chan routing.Request, 64)
	server := startSOCKS5Relay(t, socks5.DefaultConfig(), func(request routing.Request) (strategy.Selection, error) {
		select {
		case requests <- request:
		default:
		}
		return selectOutput(request)
	})
	return server, requests
}

func requireRelayRequest(t *testing.T, requests <-chan routing.Request, protocol strategy.Protocol, dst M.Socksaddr) {
	t.Helper()
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	for {
		select {
		case request := <-requests:
			if request.Protocol == protocol && request.Destination.AddrString() == dst.AddrString() &&
				(dst.Port == 0 || request.Destination.Port == dst.Port) {
				return
			}
		case <-timer.C:
			t.Fatalf("relay did not receive a %s request to %s", protocol, dst)
		}
	}
}
