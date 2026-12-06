// Package outbound opens connections through upstream proxy nodes.
package outbound

import (
	"context"
	"fmt"
	"io"
	"net"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/subscription"
)

type Dialer interface {
	DialTCP(context.Context, M.Socksaddr) (net.Conn, error)
	DialUDP(context.Context, M.Socksaddr) (net.PacketConn, error)
}

type Node struct {
	Config subscription.Node
	Dialer Dialer
	Detour *Detour
}

type NodeKey struct {
	Config subscription.Node
	Detour string
}

func (n Node) Key() NodeKey {
	key := NodeKey{Config: n.Config.Key()}
	if n.Detour != nil {
		key.Detour = n.Detour.Key
	}
	return key
}

// The protocol clients share their configuration across connections. The
// transport belongs to a single path and can be bound without changing them.
type proxyClient interface {
	dialTCP(context.Context, serverTransport, M.Socksaddr) (net.Conn, error)
	dialUDP(context.Context, serverTransport, M.Socksaddr) (net.PacketConn, error)
}

type proxyDialer struct {
	client    proxyClient
	transport serverTransport
}

func (d proxyDialer) DialTCP(ctx context.Context, dst M.Socksaddr) (net.Conn, error) {
	return d.client.dialTCP(ctx, d.transport, dst)
}

func (d proxyDialer) DialUDP(ctx context.Context, dst M.Socksaddr) (net.PacketConn, error) {
	return d.client.dialUDP(ctx, d.transport, dst)
}

// Via binds a proxy node constructed by New to a specific preceding path.
func (n Node) Via(previous Dialer) Dialer {
	dialer := n.Dialer.(proxyDialer)
	dialer.transport.previous = previous
	return dialer
}

func New(ctx context.Context, config subscription.Node) (Node, error) {
	if err := config.Validate(); err != nil {
		return Node{}, err
	}
	var client proxyClient
	var err error
	switch config.Type {
	case subscription.TypeShadowsocks:
		client, err = newShadowsocks(ctx, config)
	case subscription.TypeVLESS:
		client, err = newVLESS(ctx, config)
	case subscription.TypeSOCKS5:
		client = &socks5Dialer{
			endpoint: M.ParseSocksaddrHostPort(config.Host, config.Port),
			username: config.Username,
			password: config.Password,
		}
	case subscription.TypeVMess:
		client, err = newVMess(config)
	default:
		return Node{}, fmt.Errorf("unsupported outbound protocol %q", config.Type)
	}
	if err != nil {
		return Node{}, err
	}
	return Node{Config: config, Dialer: proxyDialer{client: client}}, nil
}

// openStream bounds both the TCP dial and the outbound handshake. The returned
// connection can outlive the context used to establish it.
func openStream[T io.Closer](ctx context.Context, transport serverTransport, dst M.Socksaddr, setup func(net.Conn) (T, error)) (T, error) {
	var zero T
	raw, err := transport.dialTCP(ctx, dst)
	if err != nil {
		return zero, err
	}
	stop := context.AfterFunc(ctx, func() { _ = raw.Close() })
	defer stop()
	if deadline, ok := ctx.Deadline(); ok {
		if err := raw.SetDeadline(deadline); err != nil {
			_ = raw.Close()
			return zero, err
		}
	}
	conn, err := setup(raw)
	if err != nil {
		_ = raw.Close()
		return zero, err
	}
	stop()
	if err := ctx.Err(); err != nil {
		_ = raw.Close()
		_ = conn.Close()
		return zero, err
	}
	if err := raw.SetDeadline(time.Time{}); err != nil {
		_ = raw.Close()
		_ = conn.Close()
		return zero, err
	}
	return conn, nil
}
