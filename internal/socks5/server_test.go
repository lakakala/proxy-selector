package socks5

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"slices"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/forward"
	"proxy-selector/internal/outbound"
	"proxy-selector/internal/routing"
	"proxy-selector/internal/strategy"
)

func testRouter(selected strategy.Selection) forward.Router {
	return forward.Router{Select: func(routing.Request) (strategy.Selection, error) { return selected, nil }}
}

type tcpDialer struct {
	outbound.Dialer
	dial func() (net.Conn, error)
}

func (d tcpDialer) DialTCP(context.Context, M.Socksaddr) (net.Conn, error) {
	return d.dial()
}

func TestConnectRetriesInCandidateOrderBeforeReply(t *testing.T) {
	var tried []int
	upstream, peer := net.Pipe()
	defer peer.Close()
	defer upstream.Close()
	succeeded := make(chan strategy.Candidate, 1)
	server := Server{Config: DefaultConfig(), Router: testRouter(strategy.Selection{
		Candidates: []strategy.Candidate{
			{Node: outbound.Node{Dialer: tcpDialer{dial: func() (net.Conn, error) {
				tried = append(tried, 1)
				return nil, errors.New("first node unavailable")
			}}}},
			{Node: outbound.Node{Dialer: tcpDialer{dial: func() (net.Conn, error) {
				tried = append(tried, 2)
				return upstream, nil
			}}}},
		},
		OnSuccess: func(node strategy.Candidate) { succeeded <- node },
	})}

	checkConnectReply(t, &server, replySuccess)
	select {
	case <-succeeded:
	default:
		t.Fatal("successful fallback did not notify the strategy")
	}
	if !slices.Equal(tried, []int{1, 2}) {
		t.Fatalf("attempt order = %v", tried)
	}
}

func TestConnectReturnsFailureWithoutCandidates(t *testing.T) {
	server := &Server{Config: DefaultConfig(), Router: testRouter(strategy.Selection{})}
	checkConnectReply(t, server, replyFailure)
}

func TestConnectSucceedsWhenDialExceedsHandshakeTimeout(t *testing.T) {
	upstream, peer := net.Pipe()
	defer peer.Close()
	defer upstream.Close()
	cfg := DefaultConfig()
	cfg.HandshakeTimeout = 50 * time.Millisecond
	server := Server{Config: cfg, Router: testRouter(strategy.Selection{
		Candidates: []strategy.Candidate{{Node: outbound.Node{Dialer: tcpDialer{dial: func() (net.Conn, error) {
			time.Sleep(120 * time.Millisecond)
			return upstream, nil
		}}}}},
	})}
	checkConnectReply(t, &server, replySuccess)
}

type udpDialer struct {
	outbound.Dialer
	dial func(context.Context, M.Socksaddr) (net.PacketConn, error)
}

func (d udpDialer) DialUDP(ctx context.Context, dst M.Socksaddr) (net.PacketConn, error) {
	return d.dial(ctx, dst)
}

type echoPacketConn struct {
	net.Conn
	peer net.Addr
}

func (c echoPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	n, err := c.Read(p)
	return n, c.peer, err
}

func (c echoPacketConn) WriteTo(p []byte, _ net.Addr) (int, error) {
	return c.Write(p)
}

func TestUDPAssociationDoesNotBlockOtherDestinationsAndCapsPaths(t *testing.T) {
	blocked := M.ParseSocksaddr("203.0.113.1:53")
	other := M.ParseSocksaddr("203.0.113.2:53")
	blockedEntered := make(chan struct{}, 1)

	dialer := udpDialer{dial: func(ctx context.Context, dst M.Socksaddr) (net.PacketConn, error) {
		if dst == blocked {
			select {
			case blockedEntered <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		client, peer := net.Pipe()
		go func() {
			defer peer.Close()
			_, _ = io.Copy(peer, peer)
		}()
		return echoPacketConn{Conn: client, peer: dst}, nil
	}}
	relaySocket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = relaySocket.Close() })
	clientSocket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = clientSocket.Close() })

	ctx, cancel := context.WithCancel(t.Context())
	assoc := association{
		socket:      relaySocket,
		router:      testRouter(strategy.Selection{Candidates: []strategy.Candidate{{Node: outbound.Node{Dialer: dialer}}}}),
		idleTimeout: time.Second,
		pending:     make(map[M.Socksaddr]chan []byte),
	}
	t.Cleanup(func() {
		cancel()
		assoc.workers.Wait()
	})
	client := clientSocket.LocalAddr().(*net.UDPAddr).AddrPort()
	assoc.dispatch(ctx, client, blocked, []byte("slow"))
	select {
	case <-blockedEntered:
	case <-time.After(time.Second):
		t.Fatal("blocked destination did not start dialing")
	}
	assoc.dispatch(ctx, client, other, []byte("fast"))
	_ = clientSocket.SetReadDeadline(time.Now().Add(time.Second))
	var raw [256]byte
	n, err := clientSocket.Read(raw[:])
	if err != nil {
		t.Fatalf("slow OpenUDP blocked another UDP destination: %v", err)
	}
	gotDst, gotPayload, valid := decodeDatagram(raw[:n])
	if !valid || gotDst != other || string(gotPayload) != "fast" {
		t.Fatalf("UDP reply = (%v, %q, valid=%v), want (%v, %q)", gotDst, gotPayload, valid, other, "fast")
	}

	// Verify maxUDPPaths cap prevents unbounded path creation.
	blockedRouter := testRouter(strategy.Selection{Candidates: []strategy.Candidate{{Node: outbound.Node{Dialer: udpDialer{
		dial: func(ctx context.Context, _ M.Socksaddr) (net.PacketConn, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}}}}})
	capCtx, capCancel := context.WithCancel(t.Context())
	capped := association{
		router:      blockedRouter,
		idleTimeout: time.Second,
		pending:     make(map[M.Socksaddr]chan []byte),
	}
	t.Cleanup(func() {
		capCancel()
		capped.workers.Wait()
	})
	for i := range maxUDPPaths + 10 {
		dst := M.SocksaddrFrom(netip.MustParseAddr("203.0.113.10"), uint16(1000+i))
		capped.dispatch(capCtx, client, dst, []byte("x"))
	}
	capped.mu.Lock()
	count := len(capped.pending)
	capped.mu.Unlock()
	if count != maxUDPPaths {
		t.Fatalf("pending UDP paths = %d, want cap %d", count, maxUDPPaths)
	}
}

func checkConnectReply(t *testing.T, server *Server, expected byte) {
	t.Helper()
	client, conn := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer conn.Close()
		_ = server.handle(t.Context(), conn)
	}()
	defer func() {
		_ = client.Close()
		<-done
	}()
	_ = client.SetDeadline(time.Now().Add(time.Second))
	if _, err := client.Write([]byte{5, 1, 0}); err != nil {
		t.Fatal(err)
	}
	var greeting [2]byte
	if _, err := io.ReadFull(client, greeting[:]); err != nil || greeting != [2]byte{5, 0} {
		t.Fatalf("method reply = %v, %v", greeting, err)
	}
	request := bytes.NewBuffer([]byte{5, 1, 0})
	if err := M.SocksaddrSerializer.WriteAddrPort(request, M.ParseSocksaddr("example.com:80")); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Write(request.Bytes()); err != nil {
		t.Fatal(err)
	}
	var reply [10]byte
	if _, err := io.ReadFull(client, reply[:]); err != nil || reply[0] != 5 || reply[1] != expected {
		t.Fatalf("SOCKS5 reply = %x, %v, want %02x", reply, err, expected)
	}
}
