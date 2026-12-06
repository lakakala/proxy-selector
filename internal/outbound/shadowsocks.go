package outbound

import (
	"context"
	"fmt"
	"net"

	shadowsocks "github.com/sagernet/sing-shadowsocks2"
	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/subscription"
)

type shadowsocksDialer struct {
	endpoint M.Socksaddr
	method   shadowsocks.Method
}

func newShadowsocks(ctx context.Context, node subscription.Node) (*shadowsocksDialer, error) {
	method, err := shadowsocks.CreateMethod(ctx, node.Method, shadowsocks.MethodOptions{
		Password: node.Password,
	})
	if err != nil {
		return nil, fmt.Errorf("create Shadowsocks method: %w", err)
	}
	return &shadowsocksDialer{endpoint: M.ParseSocksaddrHostPort(node.Host, node.Port), method: method}, nil
}

func (d *shadowsocksDialer) dialTCP(ctx context.Context, transport serverTransport, dst M.Socksaddr) (net.Conn, error) {
	return openStream(ctx, transport, d.endpoint, func(conn net.Conn) (net.Conn, error) {
		return d.method.DialConn(conn, dst)
	})
}

func (d *shadowsocksDialer) dialUDP(ctx context.Context, transport serverTransport, _ M.Socksaddr) (net.PacketConn, error) {
	conn, err := transport.dialUDP(ctx, d.endpoint)
	if err != nil {
		return nil, err
	}
	return d.method.DialPacketConn(conn), nil
}
