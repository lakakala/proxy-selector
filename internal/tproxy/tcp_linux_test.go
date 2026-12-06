package tproxy

import (
	"context"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/forward"
	"proxy-selector/internal/outbound"
	"proxy-selector/internal/routing"
	"proxy-selector/internal/strategy"
)

type interceptedConn struct {
	net.Conn
	destination net.Addr
}

func (c interceptedConn) LocalAddr() net.Addr { return c.destination }

type testDialer struct {
	outbound.Dialer
	tcp func(context.Context, M.Socksaddr) (net.Conn, error)
	udp func(context.Context, M.Socksaddr) (net.PacketConn, error)
}

func (d testDialer) DialTCP(ctx context.Context, dst M.Socksaddr) (net.Conn, error) {
	return d.tcp(ctx, dst)
}

func (d testDialer) DialUDP(ctx context.Context, dst M.Socksaddr) (net.PacketConn, error) {
	return d.udp(ctx, dst)
}

func testRouter(dialer outbound.Dialer, requests chan<- routing.Request) forward.Router {
	return forward.Router{Select: func(request routing.Request) (strategy.Selection, error) {
		requests <- request
		return strategy.Selection{Candidates: []strategy.Candidate{{Node: outbound.Node{Dialer: dialer}}}}, nil
	}}
}

func TestTCPRoutesOriginalDestinationAndRelays(t *testing.T) {
	client, accepted := net.Pipe()
	defer client.Close()
	defer accepted.Close()
	upstream, peer := net.Pipe()
	defer upstream.Close()
	defer peer.Close()
	echoDone := make(chan struct{})
	go func() {
		defer close(echoDone)
		_, _ = io.Copy(peer, peer)
	}()
	t.Cleanup(func() { <-echoDone })

	address := netip.MustParseAddrPort("[2001:db8::80]:8080")
	requests := make(chan routing.Request, 1)
	dials := make(chan M.Socksaddr, 1)
	bound := endpoint{router: testRouter(testDialer{tcp: func(_ context.Context, dst M.Socksaddr) (net.Conn, error) {
		dials <- dst
		return upstream, nil
	}}, requests)}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- bound.forwardTCP(ctx, interceptedConn{Conn: accepted, destination: net.TCPAddrFromAddrPort(address)})
	}()
	if err := client.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	const message = "transparent TCP"
	if _, err := io.WriteString(client, message); err != nil {
		t.Fatal(err)
	}
	response := make([]byte, len(message))
	if _, err := io.ReadFull(client, response); err != nil || string(response) != message {
		t.Fatalf("relayed reply = %q, %v", response, err)
	}
	require := M.SocksaddrFromNetIP(address)
	if got := <-requests; got.Protocol != strategy.TCP || got.Destination != require {
		t.Fatalf("route request = %+v, want TCP to %v", got, require)
	}
	if got := <-dials; got != require {
		t.Fatalf("dial destination = %v, want %v", got, require)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("TCP relay stayed open after cancellation")
	}
}
