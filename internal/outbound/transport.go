package outbound

import (
	"context"
	"fmt"
	"net"

	"github.com/sagernet/sing/common/bufio"
	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/subscription"
)

type serverTransport struct {
	previous Dialer
}

func (t serverTransport) dialTCP(ctx context.Context, dst M.Socksaddr) (net.Conn, error) {
	if t.previous != nil {
		return t.previous.DialTCP(ctx, dst)
	}
	return (&net.Dialer{}).DialContext(ctx, "tcp", dst.String())
}

func (t serverTransport) dialUDP(ctx context.Context, dst M.Socksaddr) (net.Conn, error) {
	if t.previous == nil {
		return (&net.Dialer{}).DialContext(ctx, "udp", dst.String())
	}
	packets, err := t.previous.DialUDP(ctx, dst)
	if err != nil {
		return nil, err
	}
	return bufio.NewBindPacketConn(packets, dst), nil
}

func NewDirect() Node {
	return Node{Config: subscription.Node{Type: "direct", Name: "direct"}, Dialer: directDialer{}}
}

type directDialer struct{}

func (directDialer) DialTCP(ctx context.Context, dst M.Socksaddr) (net.Conn, error) {
	return (serverTransport{}).dialTCP(ctx, dst)
}

func (directDialer) DialUDP(ctx context.Context, dst M.Socksaddr) (net.PacketConn, error) {
	conn, err := (serverTransport{}).dialUDP(ctx, dst)
	if err != nil {
		return nil, err
	}
	return &directPacketConn{UDPConn: conn.(*net.UDPConn), destination: dst.Unwrap()}, nil
}

type directPacketConn struct {
	*net.UDPConn
	destination M.Socksaddr
}

func (c *directPacketConn) WriteTo(payload []byte, addr net.Addr) (int, error) {
	dst := M.SocksaddrFromNet(addr).Unwrap()
	if dst != c.destination && dst != M.SocksaddrFromNet(c.RemoteAddr()).Unwrap() {
		return 0, fmt.Errorf("direct UDP socket is connected to %s", c.destination)
	}
	return c.Write(payload)
}
