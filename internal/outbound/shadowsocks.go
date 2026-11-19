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
	endpoint string
	method   shadowsocks.Method
}

func newShadowsocks(ctx context.Context, node subscription.Node) (Dialer, error) {
	method, err := shadowsocks.CreateMethod(ctx, node.Method, shadowsocks.MethodOptions{
		Password: node.Password,
	})
	if err != nil {
		return nil, fmt.Errorf("create Shadowsocks method: %w", err)
	}
	return &shadowsocksDialer{endpoint: node.Endpoint(), method: method}, nil
}

func (d *shadowsocksDialer) DialTCP(ctx context.Context, dst M.Socksaddr) (net.Conn, error) {
	return openStream(ctx, d.endpoint, func(conn net.Conn) (net.Conn, error) {
		return d.method.DialConn(conn, dst)
	})
}

func (d *shadowsocksDialer) DialUDP(ctx context.Context, _ M.Socksaddr) (net.PacketConn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "udp", d.endpoint)
	if err != nil {
		return nil, err
	}
	return d.method.DialPacketConn(conn), nil
}
