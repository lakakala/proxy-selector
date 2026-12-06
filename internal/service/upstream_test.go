package service_test

import (
	"context"
	"encoding/base64"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-shadowsocks/shadowaead"
	"github.com/sagernet/sing-vmess/vless"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"golang.org/x/net/dns/dnsmessage"
)

type upstreamFixture struct {
	link           string
	udpClosed      chan M.Socksaddr
	tcpDestination chan M.Socksaddr
}

type upstreamHandler struct {
	udpClosed      chan M.Socksaddr
	tcpDestination chan M.Socksaddr
}

func startShadowsocks(t *testing.T) upstreamFixture {
	t.Helper()
	listener := listenTCP(t)
	addr := listener.Addr().(*net.TCPAddr)
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: addr.IP, Port: addr.Port})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = socket.Close() })
	handler := upstreamHandler{tcpDestination: make(chan M.Socksaddr, 64)}
	const method, password = "aes-256-gcm", "test-password"
	service, err := shadowaead.NewService(method, nil, password, 1, &handler)
	if err != nil {
		t.Fatal(err)
	}
	accept(t, listener, func(conn net.Conn) {
		_ = service.NewConnection(t.Context(), conn, M.Metadata{Source: M.SocksaddrFromNet(conn.RemoteAddr()).Unwrap()})
	})
	udp := bufio.NewPacketConn(socket)
	go func() {
		for {
			packet := buf.NewSize(65536)
			source, err := udp.ReadPacket(packet)
			if err != nil {
				packet.Release()
				return
			}
			if err := service.NewPacket(t.Context(), udp, packet, M.Metadata{Source: source}); err != nil {
				packet.Release()
			}
		}
	}()
	auth := base64.RawURLEncoding.EncodeToString([]byte(method + ":" + password))
	return upstreamFixture{
		link:           "ss://" + auth + "@" + listener.Addr().String() + "#ss",
		tcpDestination: handler.tcpDestination,
	}
}

func startVLESS(t *testing.T) upstreamFixture {
	t.Helper()
	listener := listenTCP(t)
	handler := upstreamHandler{udpClosed: make(chan M.Socksaddr, 32), tcpDestination: make(chan M.Socksaddr, 64)}
	service := vless.NewService[string](logger.NOP(), &handler)
	const uuid = "00000000-0000-4000-8000-000000000001"
	service.UpdateUsers([]string{"test"}, []string{uuid}, []string{""})
	accept(t, listener, func(conn net.Conn) {
		_ = service.NewConnection(t.Context(), conn, M.SocksaddrFromNet(conn.RemoteAddr()).Unwrap(), nil)
	})
	return upstreamFixture{
		link:           "vless://" + uuid + "@" + listener.Addr().String() + "?type=tcp#vless",
		udpClosed:      handler.udpClosed,
		tcpDestination: handler.tcpDestination,
	}
}

func (*upstreamHandler) NewError(context.Context, error) {}

func (h *upstreamHandler) NewConnection(ctx context.Context, in net.Conn, metadata M.Metadata) error {
	h.observeTCP(metadata.Destination)
	return relayTCP(ctx, in, metadata.Destination)
}

func (h *upstreamHandler) NewConnectionEx(ctx context.Context, in net.Conn, _, dst M.Socksaddr, closeHandler N.CloseHandlerFunc) {
	h.observeTCP(dst)
	err := relayTCP(ctx, in, dst)
	if closeHandler != nil {
		closeHandler(err)
	}
}

func (h *upstreamHandler) observeTCP(dst M.Socksaddr) {
	select {
	case h.tcpDestination <- dst:
	default:
	}
}

func (h *upstreamHandler) NewPacketConnection(ctx context.Context, in N.PacketConn, _ M.Metadata) error {
	return h.relayUDP(ctx, in)
}

func (h *upstreamHandler) NewPacketConnectionEx(ctx context.Context, in N.PacketConn, _, dst M.Socksaddr, closeHandler N.CloseHandlerFunc) {
	err := h.relayUDP(ctx, in)
	if closeHandler != nil {
		closeHandler(err)
	}
	select {
	case h.udpClosed <- dst:
	default:
	}
}

func relayTCP(ctx context.Context, in net.Conn, dst M.Socksaddr) error {
	defer in.Close()
	out, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "tcp", dst.String())
	if err != nil {
		return err
	}
	defer out.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = io.Copy(out, in)
		_ = N.CloseWrite(out)
	}()
	_, err = io.Copy(in, out)
	_ = in.Close()
	<-done
	return err
}

func (h *upstreamHandler) relayUDP(ctx context.Context, in N.PacketConn) error {
	defer in.Close()
	// The Shadowsocks test server's packet connection needs a deadline even
	// after the client closes its own UDP socket. XUDP has stream EOF instead.
	_ = in.SetReadDeadline(time.Now().Add(2 * time.Second))
	input := make([]byte, 65536)
	response := make([]byte, 65536)
	for {
		packet := buf.With(input)
		dst, err := in.ReadPacket(packet)
		if err != nil {
			return err
		}
		out, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "udp", dst.String())
		if err != nil {
			return err
		}
		_ = out.SetDeadline(time.Now().Add(2 * time.Second))
		_, err = out.Write(packet.Bytes())
		if err != nil {
			_ = out.Close()
			return err
		}
		n, err := out.Read(response)
		source := M.SocksaddrFromNet(out.RemoteAddr()).Unwrap()
		_ = out.Close()
		if err != nil {
			return err
		}
		if _, err := bufio.WritePacketBuffer(in, buf.As(response[:n]), source); err != nil {
			return err
		}
		_ = in.SetReadDeadline(time.Now().Add(2 * time.Second))
	}
}

func listenTCP(t *testing.T) *net.TCPListener {
	t.Helper()
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	return listener
}

func accept(t *testing.T, listener *net.TCPListener, handle func(net.Conn)) {
	t.Helper()
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				stop := context.AfterFunc(t.Context(), func() { _ = conn.Close() })
				defer stop()
				handle(conn)
			}()
		}
	}()
}

type udpFixture struct {
	addr    M.Socksaddr
	enabled atomic.Bool
	count   atomic.Int64
}

func startUDP(t *testing.T, dns bool, enabled bool) *udpFixture {
	t.Helper()
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = socket.Close() })
	f := &udpFixture{addr: M.SocksaddrFromNet(socket.LocalAddr()).Unwrap()}
	f.enabled.Store(enabled)
	go func() {
		wire := make([]byte, 65536)
		for {
			length, remote, err := socket.ReadFromUDP(wire)
			if err != nil {
				return
			}
			f.count.Add(1)
			if !f.enabled.Load() {
				continue
			}
			packet := wire[:length]
			if dns {
				var message dnsmessage.Message
				if err := message.Unpack(packet); err != nil {
					continue
				}
				message.Response = true
				packet, err = message.Pack()
				if err != nil {
					continue
				}
			}
			_, _ = socket.WriteToUDP(packet, remote)
		}
	}()
	return f
}
