package forward

import (
	"bytes"
	"context"
	"errors"
	"io"
	"iter"
	"net"
	"slices"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/outbound"
	"proxy-selector/internal/routing"
	"proxy-selector/internal/strategy"
)

func TestUDPDetourRetriesFirstDatagramBeforeCommittingPath(t *testing.T) {
	var events []string
	bad := &testPackets{write: func() error {
		events = append(events, "bad write")
		return errors.New("first datagram failed")
	}, close: func() { events = append(events, "bad closed") }}
	good := &testPackets{write: func() error {
		events = append(events, "good write")
		return nil
	}, close: func() {}}
	node := outbound.Node{Detour: &outbound.Detour{
		Key: "prefix",
		Paths: func(_ context.Context, _ outbound.Node, networks outbound.Networks, probe bool) iter.Seq[outbound.Path] {
			if networks != outbound.NetworkUDP || probe {
				t.Fatalf("expected an application UDP attempt, got %v and probe=%v", networks, probe)
			}
			return slices.Values([]outbound.Path{
				{Dialer: testUDPDialer{packets: bad}, OnSuccess: func() { events = append(events, "bad success") }},
				{Dialer: testUDPDialer{packets: good}, OnSuccess: func() { events = append(events, "good success") }},
			})
		},
	}}
	router := Router{Select: func(routing.Request) (strategy.Selection, error) {
		return strategy.Selection{
			Candidates: []strategy.Candidate{{Node: node}},
			OnSuccess:  func(strategy.Candidate) { events = append(events, "exit success") },
		}, nil
	}}
	conn, err := router.OpenUDP(t.Context(), M.ParseSocksaddr("target.example.test:53"), []byte("payload"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	want := []string{"bad write", "bad closed", "good write", "good success", "exit success"}
	if conn != good || !slices.Equal(events, want) {
		t.Fatalf("connection = %p, events = %v, want %p and %v", conn, events, good, want)
	}
}

func TestTryNodesReportsFailureAndSkipsClientCancellation(t *testing.T) {
	var events []string
	badNode := outbound.Node{
		Dialer: failingDialer{err: errors.New("dial refused")},
		Detour: &outbound.Detour{
			Key: "prefix",
			Paths: func(context.Context, outbound.Node, outbound.Networks, bool) iter.Seq[outbound.Path] {
				return slices.Values([]outbound.Path{
					{
						Dialer:    failingDialer{err: errors.New("prefix failed")},
						OnFailure: func() { events = append(events, "prefix failure") },
					},
				})
			},
		},
	}
	router := Router{Select: func(routing.Request) (strategy.Selection, error) {
		return strategy.Selection{
			Candidates: []strategy.Candidate{{Node: badNode}},
			OnFailure:  func(strategy.Candidate) { events = append(events, "exit failure") },
		}, nil
	}}
	if _, err := router.DialTCP(t.Context(), M.ParseSocksaddr("example.test:80")); err == nil {
		t.Fatal("expected dial failure")
	}
	if want := []string{"prefix failure", "exit failure"}; !slices.Equal(events, want) {
		t.Fatalf("failure events = %v, want %v", events, want)
	}

	// Client-initiated cancellation must not penalize the proxy node.
	events = nil
	canceledCtx, cancel := context.WithCancel(t.Context())
	blockingRouter := Router{Select: func(routing.Request) (strategy.Selection, error) {
		return strategy.Selection{
			Candidates: []strategy.Candidate{{Node: outbound.Node{Dialer: blockingDialer{onDial: cancel}}}},
			OnFailure:  func(strategy.Candidate) { events = append(events, "canceled failure") },
		}, nil
	}}
	if _, err := blockingRouter.DialTCP(canceledCtx, M.ParseSocksaddr("example.test:80")); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled dial error = %v, want context.Canceled", err)
	}
	if len(events) != 0 {
		t.Fatalf("client cancellation triggered failure callbacks: %v", events)
	}
}

type failingDialer struct {
	outbound.Dialer
	err error
}

func (d failingDialer) DialTCP(context.Context, M.Socksaddr) (net.Conn, error) {
	return nil, d.err
}

type blockingDialer struct {
	outbound.Dialer
	onDial func()
}

func (d blockingDialer) DialTCP(ctx context.Context, _ M.Socksaddr) (net.Conn, error) {
	d.onDial()
	<-ctx.Done()
	return nil, ctx.Err()
}

type testUDPDialer struct {
	outbound.Dialer
	packets net.PacketConn
}

func (d testUDPDialer) DialUDP(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return d.packets, nil
}

type testPackets struct {
	net.PacketConn
	write func() error
	close func()
}

func (c *testPackets) WriteTo(payload []byte, _ net.Addr) (int, error) {
	if err := c.write(); err != nil {
		return 0, err
	}
	return len(payload), nil
}

func (c *testPackets) Close() error {
	c.close()
	return nil
}

func (*testPackets) SetWriteDeadline(time.Time) error { return nil }

type noHalfCloseConn struct {
	net.Conn
	unsupported bool
}

func (c noHalfCloseConn) CloseWrite() error {
	if c.unsupported {
		return errors.ErrUnsupported
	}
	return nil
}

type plainConn struct {
	net.Conn
}

func tcpLoopbackPair(t *testing.T) (*net.TCPConn, *net.TCPConn) {
	t.Helper()
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	accepted := make(chan *net.TCPConn, 1)
	go func() {
		conn, err := listener.AcceptTCP()
		if err == nil {
			accepted <- conn
		}
	}()
	client, err := net.DialTCP("tcp4", nil, listener.Addr().(*net.TCPAddr))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	server := <-accepted
	t.Cleanup(func() { _ = server.Close() })
	return client, server
}

func TestRelayTCPDrainsResponseWhenUpstreamLacksHalfClose(t *testing.T) {
	for _, tc := range []struct {
		name string
		wrap func(net.Conn) net.Conn
	}{
		{"no CloseWrite method", func(c net.Conn) net.Conn { return plainConn{c} }},
		{"ErrUnsupported CloseWrite", func(c net.Conn) net.Conn { return noHalfCloseConn{Conn: c, unsupported: true} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clientPeer, client := tcpLoopbackPair(t)
			upstream, origin := tcpLoopbackPair(t)
			done := make(chan struct{})
			go func() {
				defer close(done)
				relayTCP(t.Context(), client, tc.wrap(upstream), client, 200*time.Millisecond)
			}()

			req := []byte("GET / HTTP/1.0\r\n\r\n")
			if _, err := clientPeer.Write(req); err != nil {
				t.Fatal(err)
			}
			if err := clientPeer.CloseWrite(); err != nil {
				t.Fatal(err)
			}

			gotReq := make([]byte, len(req))
			if _, err := io.ReadFull(origin, gotReq); err != nil || !bytes.Equal(gotReq, req) {
				t.Fatalf("origin read = %q, %v", gotReq, err)
			}
			// Delay longer than a round-trip so the relay has already processed client EOF.
			time.Sleep(40 * time.Millisecond)
			resp := []byte("HTTP/1.0 200 OK\r\n\r\nfull response payload")
			if _, err := origin.Write(resp); err != nil {
				t.Fatal(err)
			}
			_ = origin.Close()

			_ = clientPeer.SetReadDeadline(time.Now().Add(time.Second))
			gotResp, err := io.ReadAll(clientPeer)
			if err != nil || !bytes.Equal(gotResp, resp) {
				t.Fatalf("client response = %q, %v, want %q", gotResp, err, resp)
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("RelayTCP did not finish after origin closed")
			}
		})
	}
}

func TestRelayTCPClosesIdleUpstreamAfterHalfCloseFallback(t *testing.T) {
	clientPeer, client := tcpLoopbackPair(t)
	upstream, origin := tcpLoopbackPair(t)
	defer origin.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		relayTCP(t.Context(), client, plainConn{upstream}, client, 60*time.Millisecond)
	}()
	_ = clientPeer.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("RelayTCP leaked an idle connection without CloseWrite")
	}
}
