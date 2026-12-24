package forward

import (
	"context"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/outbound"
	"proxy-selector/internal/routing"
	"proxy-selector/internal/strategy"
	"proxy-selector/internal/subscription"
)

type trafficTotals struct {
	upload      int64
	download    int64
	connections int64
}

type fakeTrafficRecorder struct {
	mu     sync.Mutex
	active map[int]struct {
		key   TrafficKey
		drain func() (int64, int64)
	}
	nextID int
	totals map[TrafficKey]trafficTotals
}

func newFakeTrafficRecorder() *fakeTrafficRecorder {
	return &fakeTrafficRecorder{
		active: make(map[int]struct {
			key   TrafficKey
			drain func() (int64, int64)
		}),
		totals: make(map[TrafficKey]trafficTotals),
	}
}

func (r *fakeTrafficRecorder) Track(key TrafficKey, _ time.Time, drain func() (int64, int64)) func(time.Time) {
	r.mu.Lock()
	r.nextID++
	id := r.nextID
	r.active[id] = struct {
		key   TrafficKey
		drain func() (int64, int64)
	}{key: key, drain: drain}
	cur := r.totals[key]
	cur.connections++
	r.totals[key] = cur
	r.mu.Unlock()

	return func(time.Time) {
		up, down := drain()
		r.mu.Lock()
		delete(r.active, id)
		cur := r.totals[key]
		cur.upload += up
		cur.download += down
		r.totals[key] = cur
		r.mu.Unlock()
	}
}

func (r *fakeTrafficRecorder) AddDelta(key TrafficKey, up, down int64, _ time.Time) {
	r.mu.Lock()
	cur := r.totals[key]
	cur.upload += up
	cur.download += down
	r.totals[key] = cur
	r.mu.Unlock()
}

func (r *fakeTrafficRecorder) flushActive() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, entry := range r.active {
		up, down := entry.drain()
		cur := r.totals[entry.key]
		cur.upload += up
		cur.download += down
		r.totals[entry.key] = cur
	}
}

func (r *fakeTrafficRecorder) get(key TrafficKey) trafficTotals {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.totals[key]
}

type socksaddrPacketConn struct {
	net.PacketConn
}

func (c socksaddrPacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	if saddr, ok := addr.(M.Socksaddr); ok {
		addr = saddr.UDPAddr()
	}
	return c.PacketConn.WriteTo(p, addr)
}

type staticUDPDialer struct {
	conn net.PacketConn
}

func (d staticUDPDialer) DialTCP(context.Context, M.Socksaddr) (net.Conn, error) {
	return nil, net.ErrClosed
}

func (d staticUDPDialer) DialUDP(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return socksaddrPacketConn{PacketConn: d.conn}, nil
}

func TestRouterTrafficRecordingTCPUDPDomainIPAndInternalSkip(t *testing.T) {
	rec := newFakeTrafficRecorder()

	// 1. TCP domain connection with mid-stream flush + close.
	peerTCP, upstreamTCP := tcpLoopbackPair(t)
	defer peerTCP.Close()
	defer upstreamTCP.Close()

	router := Router{
		Input:   &InputMeta{Type: "socks5", Group: 0},
		Traffic: rec,
		SelectWithMeta: func(routing.Request) (strategy.Selection, RouteMeta, error) {
			return strategy.Selection{
					Candidates: []strategy.Candidate{{
						Node: outbound.Node{
							Config: subscription.Node{Name: "Node-A"},
							Dialer: successTCPDialer{conn: upstreamTCP},
						},
					}},
				}, RouteMeta{
					RuleIndex: 0,
					RuleType:  "all",
					OutputKey: "main",
				}, nil
		},
	}

	conn, err := router.DialTCP(t.Context(), M.ParseSocksaddrHostPort("Example.COM.", 443))
	if err != nil {
		t.Fatalf("DialTCP error = %v", err)
	}
	if _, err := conn.Write([]byte("hello")); err != nil {
		t.Fatalf("Write error = %v", err)
	}
	buf := make([]byte, 16)
	if n, err := peerTCP.Read(buf); err != nil || string(buf[:n]) != "hello" {
		t.Fatalf("peer read = %q, %v", buf[:n], err)
	}
	// Mid-stream flush must capture the first 5 upload bytes without double-counting later.
	rec.flushActive()

	if _, err := peerTCP.Write([]byte("world-reply")); err != nil {
		t.Fatalf("peer Write error = %v", err)
	}
	if n, err := conn.Read(buf); err != nil || string(buf[:n]) != "world-reply" {
		t.Fatalf("conn Read = %q, %v", buf[:n], err)
	}
	if _, err := conn.Write([]byte("!")); err != nil {
		t.Fatalf("second Write error = %v", err)
	}
	_ = conn.Close()

	keyDomain := TrafficKey{Domain: "example.com", OutputKey: "main", IsIP: false}
	if got := rec.get(keyDomain); got != (trafficTotals{upload: 6, download: 11, connections: 1}) {
		t.Fatalf("TCP domain totals = %+v, want {upload:6 download:11 connections:1}", got)
	}

	// 2. UDP literal IP connection (first datagram sent in OpenUDP must be counted).
	udpPeer, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer udpPeer.Close()
	udpClient, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer udpClient.Close()

	udpRouter := Router{
		Input:   &InputMeta{Type: "tproxy", Group: 0},
		Traffic: rec,
		SelectWithMeta: func(routing.Request) (strategy.Selection, RouteMeta, error) {
			return strategy.Selection{
				Candidates: []strategy.Candidate{{
					Node: outbound.Node{
						Config: subscription.Node{Name: "Direct"},
						Dialer: staticUDPDialer{conn: udpClient},
					},
				}},
			}, RouteMeta{OutputKey: "direct"}, nil
		},
	}
	udpDst := M.SocksaddrFromNetIP(udpPeer.LocalAddr().(*net.UDPAddr).AddrPort())
	pconn, err := udpRouter.OpenUDP(t.Context(), udpDst, []byte("first-dgram"))
	if err != nil {
		t.Fatalf("OpenUDP error = %v", err)
	}
	var recv [64]byte
	n, from, err := udpPeer.ReadFromUDP(recv[:])
	if err != nil || string(recv[:n]) != "first-dgram" {
		t.Fatalf("udpPeer ReadFromUDP = %q, %v", recv[:n], err)
	}
	if _, err := udpPeer.WriteToUDP([]byte("pong-123"), from); err != nil {
		t.Fatalf("udpPeer WriteToUDP error = %v", err)
	}
	n, _, err = pconn.ReadFrom(recv[:])
	if err != nil || string(recv[:n]) != "pong-123" {
		t.Fatalf("pconn ReadFrom = %q, %v", recv[:n], err)
	}
	if _, err := pconn.WriteTo([]byte("two"), udpPeer.LocalAddr()); err != nil {
		t.Fatalf("pconn WriteTo error = %v", err)
	}
	_ = pconn.Close()

	keyIP := TrafficKey{Domain: netip.MustParseAddr("127.0.0.1").String(), OutputKey: "direct", IsIP: true}
	if got := rec.get(keyIP); got != (trafficTotals{upload: 14, download: 8, connections: 1}) {
		t.Fatalf("UDP IP totals = %+v, want {upload:14 download:8 connections:1}", got)
	}

	// 3. Internal router traffic (e.g. geodata downloads) must NOT be recorded.
	p1, p2 := tcpLoopbackPair(t)
	defer p1.Close()
	defer p2.Close()
	internalRouter := Router{
		Input:   &InputMeta{Type: "geodata", Group: -1, Internal: true},
		Traffic: rec,
		SelectWithMeta: func(routing.Request) (strategy.Selection, RouteMeta, error) {
			return strategy.Selection{
				Candidates: []strategy.Candidate{{
					Node: outbound.Node{
						Config: subscription.Node{Name: "Node-A"},
						Dialer: successTCPDialer{conn: p2},
					},
				}},
			}, RouteMeta{OutputKey: "main"}, nil
		},
	}
	ic, err := internalRouter.DialTCP(t.Context(), M.ParseSocksaddrHostPort("internal.example.com", 443))
	if err != nil {
		t.Fatalf("internal DialTCP error = %v", err)
	}
	_, _ = ic.Write([]byte("internal"))
	_ = ic.Close()
	if got := rec.get(TrafficKey{Domain: "internal.example.com", OutputKey: "main"}); got != (trafficTotals{}) {
		t.Fatalf("internal request should not be recorded, got %+v", got)
	}
}
