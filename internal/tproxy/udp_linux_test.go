package tproxy

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/netip"
	"reflect"
	"sync"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/sagernet/sing/common/control"
	M "github.com/sagernet/sing/common/metadata"
	"golang.org/x/sys/unix"

	"proxy-selector/internal/forward"
	"proxy-selector/internal/routing"
	"proxy-selector/internal/strategy"
)

func socketMessage(level, kind int32, data []byte) []byte {
	message := make([]byte, unix.CmsgSpace(len(data)))
	header := (*unix.Cmsghdr)(unsafe.Pointer(&message[0]))
	header.Level = level
	header.Type = kind
	header.SetLen(unix.CmsgLen(len(data)))
	copy(message[unix.CmsgLen(0):], data)
	return message
}

func TestOriginalDestination(t *testing.T) {
	ipv4 := make([]byte, unix.SizeofSockaddrInet4)
	binary.NativeEndian.PutUint16(ipv4, unix.AF_INET)
	binary.BigEndian.PutUint16(ipv4[2:], 5353)
	copy(ipv4[4:8], []byte{192, 0, 2, 4})
	v4Message := socketMessage(unix.SOL_IP, unix.IP_ORIGDSTADDR, ipv4)
	ipv6 := make([]byte, unix.SizeofSockaddrInet6)
	binary.NativeEndian.PutUint16(ipv6, unix.AF_INET6)
	binary.BigEndian.PutUint16(ipv6[2:], 443)
	copy(ipv6[8:24], netip.MustParseAddr("fe80::1").AsSlice())
	binary.NativeEndian.PutUint32(ipv6[24:], 7)
	v6Message := socketMessage(unix.SOL_IPV6, unix.IPV6_ORIGDSTADDR, ipv6)
	unrelated := socketMessage(unix.SOL_IP, unix.IP_TTL, make([]byte, 4))
	for _, tt := range []struct {
		name    string
		control []byte
		flags   int
		want    string
	}{
		{"IPv4", v4Message, 0, "192.0.2.4:5353"},
		{"IPv6 with scope", append(unrelated, v6Message...), 0, "[fe80::1%7]:443"},
		{"missing", nil, 0, ""},
		{"wrong type", unrelated, 0, ""},
		{"short IPv4 address", socketMessage(unix.SOL_IP, unix.IP_ORIGDSTADDR, ipv4[:8]), 0, ""},
		{"short IPv6 address", socketMessage(unix.SOL_IPV6, unix.IPV6_ORIGDSTADDR, ipv6[:24]), 0, ""},
		{"truncated payload", v4Message, unix.MSG_TRUNC, ""},
		{"truncated metadata", v6Message, unix.MSG_CTRUNC, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := originalDestination(tt.control, tt.flags)
			if tt.want == "" {
				if err == nil {
					t.Fatalf("original destination = %v, want an error", got)
				}
				return
			}
			if err != nil || got != netip.MustParseAddrPort(tt.want) {
				t.Fatalf("original destination = %v, %v, want %s", got, err, tt.want)
			}
		})
	}
}

func TestOriginalDestinationFromLinuxUDP(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:0", "[::1]:0"} {
		t.Run(addr, func(t *testing.T) {
			address := netip.MustParseAddrPort(addr)
			network := socketNetwork("udp", address.Addr())
			level, option := unix.SOL_IP, unix.IP_RECVORIGDSTADDR
			if address.Addr().Is6() {
				level, option = unix.SOL_IPV6, unix.IPV6_RECVORIGDSTADDR
			}
			listen := net.ListenConfig{Control: func(_, _ string, raw syscall.RawConn) error {
				return control.Raw(raw, func(fd uintptr) error { return unix.SetsockoptInt(int(fd), level, option, 1) })
			}}
			conn, err := listen.ListenPacket(t.Context(), network, address.String())
			if address.Addr().Is6() && (errors.Is(err, unix.EAFNOSUPPORT) || errors.Is(err, unix.EADDRNOTAVAIL)) {
				t.Skipf("IPv6 loopback unavailable: %v", err)
			}
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			udp := conn.(*net.UDPConn)
			target := udp.LocalAddr().(*net.UDPAddr)
			client, err := net.DialUDP(network, nil, target)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			if _, err := client.Write([]byte("test")); err != nil {
				t.Fatal(err)
			}
			var payload [16]byte
			var data [128]byte
			_ = udp.SetReadDeadline(time.Now().Add(time.Second))
			_, n, flags, _, err := udp.ReadMsgUDPAddrPort(payload[:], data[:])
			if err != nil {
				t.Fatal(err)
			}
			if got, err := originalDestination(data[:n], flags); err != nil || got != target.AddrPort() {
				t.Fatalf("kernel original destination = %v, %v, want %v", got, err, target)
			}
		})
	}
}

type packetPipe struct{ net.Conn }

func (p packetPipe) ReadFrom(b []byte) (int, net.Addr, error) {
	n, err := p.Read(b)
	return n, p.RemoteAddr(), err
}

func (p packetPipe) WriteTo(b []byte, _ net.Addr) (int, error) { return p.Write(b) }

func echoPacketDialer(ctx context.Context, _ M.Socksaddr) (net.PacketConn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conn, peer := net.Pipe()
	go func() {
		defer peer.Close()
		_, _ = io.Copy(peer, peer)
	}()
	return packetPipe{conn}, nil
}

type udpReply struct {
	flow    udpFlow
	payload string
}

type testReplySocket struct {
	net.PacketConn
	origin  netip.AddrPort
	replies chan<- udpReply
	closed  chan struct{}
	close   sync.Once
}

func (s *testReplySocket) WriteTo(b []byte, addr net.Addr) (int, error) {
	client, ok := addr.(*net.UDPAddr)
	if !ok {
		return 0, errors.New("reply address must be a UDP address")
	}
	select {
	case s.replies <- udpReply{flow: udpFlow{client: client.AddrPort(), destination: s.origin}, payload: string(b)}:
		return len(b), nil
	case <-s.closed:
		return 0, net.ErrClosed
	}
}

func (*testReplySocket) SetWriteDeadline(time.Time) error { return nil }

func (s *testReplySocket) Close() error {
	s.close.Do(func() { close(s.closed) })
	return nil
}

func TestUDPFlowsRouteOnceAndCloseWhenIdle(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	requests := make(chan routing.Request, 8)
	replies := make(chan udpReply, 8)
	sockets := make(chan *testReplySocket, 8)
	flows := udpFlows{
		router: testRouter(testDialer{udp: echoPacketDialer}, requests),
		bindReply: func(_ context.Context, origin netip.AddrPort) (net.PacketConn, error) {
			socket := &testReplySocket{origin: origin, replies: replies, closed: make(chan struct{})}
			sockets <- socket
			return socket, nil
		},
		idleTimeout: 150 * time.Millisecond,
		pending:     make(map[udpFlow]chan []byte),
	}
	t.Cleanup(func() {
		cancel()
		flows.workers.Wait()
	})
	client := netip.MustParseAddrPort("192.0.2.1:4000")
	first := netip.MustParseAddrPort("203.0.113.1:5353")
	flowsAndPayloads := []udpReply{
		{udpFlow{client, first}, "one"},
		{udpFlow{client, first}, "two"},
		{udpFlow{client, netip.MustParseAddrPort("203.0.113.1:5354")}, "another destination"},
		{udpFlow{netip.MustParseAddrPort("192.0.2.2:4000"), first}, "another client"},
	}
	want := make(map[udpFlow][]string)
	for _, packet := range flowsAndPayloads {
		want[packet.flow] = append(want[packet.flow], packet.payload)
		payload := []byte(packet.payload)
		flows.dispatch(ctx, packet.flow, payload)
		clear(payload)
	}

	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	got := make(map[udpFlow][]string)
	for range flowsAndPayloads {
		select {
		case reply := <-replies:
			got[reply.flow] = append(got[reply.flow], reply.payload)
		case <-timer.C:
			t.Fatalf("timed out waiting for relayed datagrams, received %v", got)
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("relayed packets = %v, want %v", got, want)
	}
	closed := make(chan struct{})
	go func() {
		flows.workers.Wait()
		close(closed)
	}()
	select {
	case <-closed:
	case <-timer.C:
		t.Fatal("idle UDP paths did not close")
	}
	if len(flows.pending) != 0 || len(requests) != 3 || len(sockets) != 3 {
		t.Fatalf("pending paths = %d, selections = %d, reply sockets = %d", len(flows.pending), len(requests), len(sockets))
	}
	if req := <-requests; req.Protocol != strategy.UDP || !req.Destination.IsIP() {
		t.Fatalf("expected route selection for a literal UDP destination, got %+v", req)
	}
	for range 3 {
		socket := <-sockets
		select {
		case <-socket.closed:
		default:
			t.Fatalf("reply socket for %s was not closed", socket.origin)
		}
	}
}

func TestUDPFlowQueueDoesNotBlockOtherDestinations(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	blocked := netip.MustParseAddrPort("203.0.113.1:53")
	other := netip.MustParseAddrPort("203.0.113.2:53")
	client := netip.MustParseAddrPort("192.0.2.1:4000")
	started := make(chan netip.AddrPort, 2)
	flows := udpFlows{
		router: forward.Router{},
		bindReply: func(ctx context.Context, origin netip.AddrPort) (net.PacketConn, error) {
			started <- origin
			<-ctx.Done()
			return nil, ctx.Err()
		},
		pending: make(map[udpFlow]chan []byte),
	}
	t.Cleanup(func() {
		cancel()
		flows.workers.Wait()
	})
	blockedFlow := udpFlow{client, blocked}
	flows.dispatch(ctx, blockedFlow, []byte("first"))
	select {
	case got := <-started:
		if got != blocked {
			t.Fatalf("first flow bound %s, want %s", got, blocked)
		}
	case <-time.After(time.Second):
		t.Fatal("first flow did not start")
	}
	for range maxQueuedUDPDatagrams + 3 {
		flows.dispatch(ctx, blockedFlow, []byte("queued"))
	}
	flows.mu.Lock()
	queued := len(flows.pending[blockedFlow])
	flows.mu.Unlock()
	if queued != maxQueuedUDPDatagrams {
		t.Fatalf("queued datagrams = %d, want %d", queued, maxQueuedUDPDatagrams)
	}
	flows.dispatch(ctx, udpFlow{client, other}, []byte("separate flow"))
	select {
	case got := <-started:
		if got != other {
			t.Fatalf("next flow bound %s, want %s", got, other)
		}
	case <-time.After(time.Second):
		t.Fatal("a slow flow blocked another destination")
	}
}
