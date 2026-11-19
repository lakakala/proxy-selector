// Package outbound opens connections via subscription nodes.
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
}

func New(ctx context.Context, config subscription.Node) (Node, error) {
	var dialer Dialer
	var err error
	switch config.Type {
	case subscription.TypeShadowsocks:
		dialer, err = newShadowsocks(ctx, config)
	case subscription.TypeVLESS:
		dialer, err = newVLESS(ctx, config)
	default:
		return Node{}, fmt.Errorf("unsupported outbound protocol %q", config.Type)
	}
	if err != nil {
		return Node{}, err
	}
	return Node{Config: config, Dialer: dialer}, nil
}

// openStream bounds both the TCP dial and the outbound handshake. The returned
// connection can outlive the context used to establish it.
func openStream[T io.Closer](ctx context.Context, addr string, setup func(net.Conn) (T, error)) (T, error) {
	var zero T
	raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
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
		return zero, err
	}
	if err := raw.SetDeadline(time.Time{}); err != nil {
		_ = raw.Close()
		return zero, err
	}
	return conn, nil
}
