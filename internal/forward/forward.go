// Package forward opens and relays connections through the active strategy.
package forward

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing/common"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"proxy-selector/internal/outbound"
	"proxy-selector/internal/routing"
	"proxy-selector/internal/strategy"
)

const (
	dialBudget           = 15 * time.Second
	attemptTimeout       = 5 * time.Second
	halfCloseIdleTimeout = 5 * time.Second
)

type Router struct {
	Select func(routing.Request) (strategy.Selection, error)
}

// ErrBlackhole tells an input to discard the request at its protocol boundary.
var ErrBlackhole = errors.New("blocked by blackhole output")

func (r Router) DialTCP(ctx context.Context, dst M.Socksaddr) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, dialBudget)
	defer cancel()
	selected, err := r.Select(routing.Request{Protocol: strategy.TCP, Destination: dst, Context: ctx})
	if err != nil {
		return nil, err
	}
	return tryNodes(ctx, selected, outbound.NetworkTCP, func(ctx context.Context, dialer outbound.Dialer) (net.Conn, error) {
		return dialer.DialTCP(ctx, dst)
	})
}

// OpenUDP sends the first datagram as part of selecting an upstream path.
func (r Router) OpenUDP(ctx context.Context, dst M.Socksaddr, payload []byte) (net.PacketConn, error) {
	ctx, cancel := context.WithTimeout(ctx, dialBudget)
	defer cancel()
	selected, err := r.Select(routing.Request{Protocol: strategy.UDP, Destination: dst, Context: ctx})
	if err != nil {
		return nil, err
	}
	return tryNodes(ctx, selected, outbound.NetworkUDP, func(ctx context.Context, dialer outbound.Dialer) (net.PacketConn, error) {
		conn, err := dialer.DialUDP(ctx, dst)
		if err != nil {
			return nil, err
		}
		if err := writeDatagram(ctx, conn, dst, payload); err != nil {
			_ = conn.Close()
			return nil, err
		}
		return conn, nil
	})
}

func SendUDP(ctx context.Context, conn net.PacketConn, dst net.Addr, payload []byte) error {
	attempt, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	return writeDatagram(attempt, conn, dst, payload)
}

func writeDatagram(ctx context.Context, conn net.PacketConn, dst net.Addr, payload []byte) error {
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetWriteDeadline(deadline); err != nil {
			return err
		}
	}
	n, err := conn.WriteTo(payload, dst)
	stop()
	if err != nil {
		return err
	}
	if n != len(payload) {
		return io.ErrShortWrite
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return conn.SetWriteDeadline(time.Time{})
}

func tryNodes[T io.Closer](ctx context.Context, selection strategy.Selection, network outbound.Networks,
	open func(context.Context, outbound.Dialer) (T, error),
) (T, error) {
	var zero T
	var lastErr error
	for _, candidate := range selection.Candidates {
		if ctx.Err() != nil {
			break
		}
		attempt, cancel := context.WithTimeout(ctx, attemptTimeout)
		conn, err := outbound.TryPaths(attempt, candidate.Node, network, false, open)
		cancel()
		if err != nil {
			if selection.OnFailure != nil && !errors.Is(ctx.Err(), context.Canceled) {
				selection.OnFailure(candidate)
			}
			lastErr = err
			continue
		}
		if selection.OnSuccess != nil {
			selection.OnSuccess(candidate)
		}
		return conn, nil
	}
	if lastErr != nil {
		return zero, fmt.Errorf("all attempted nodes failed: %w", lastErr)
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return zero, errors.New("no healthy upstream node")
}

// RelayTCP uses clientInput to preserve bytes buffered by the entry protocol
// during negotiation, while half-closing the underlying connections on EOF.
func RelayTCP(ctx context.Context, client, upstream net.Conn, clientInput io.Reader) {
	relayTCP(ctx, client, upstream, clientInput, halfCloseIdleTimeout)
}

func relayTCP(ctx context.Context, client, upstream net.Conn, clientInput io.Reader, idleTimeout time.Duration) {
	closeBoth := func() {
		_ = client.Close()
		_ = upstream.Close()
	}
	stop := context.AfterFunc(ctx, closeBoth)
	defer stop()
	defer closeBoth()

	type readState struct {
		peerClosed atomic.Bool
		deadlineMu sync.Mutex
	}
	var clientRead, upstreamRead readState
	setIdleDeadline := func(conn net.Conn, state *readState) bool {
		state.deadlineMu.Lock()
		defer state.deadlineMu.Unlock()
		return conn.SetReadDeadline(time.Now().Add(idleTimeout)) == nil
	}

	copyHalf := func(dst net.Conn, dstRead *readState, src net.Conn, srcReader io.Reader, srcRead *readState) {
		buf := make([]byte, 32*1024)
		for {
			if srcRead.peerClosed.Load() {
				setIdleDeadline(src, srcRead)
			}
			n, readErr := srcReader.Read(buf)
			if n > 0 {
				if _, writeErr := dst.Write(buf[:n]); writeErr != nil {
					closeBoth()
					return
				}
			}
			if readErr != nil {
				if readErr != io.EOF {
					closeBoth()
					return
				}
				if half, ok := common.Cast[N.WriteCloser](dst); ok {
					err := half.CloseWrite()
					if err == nil {
						return
					}
					if !errors.Is(err, errors.ErrUnsupported) {
						closeBoth()
						return
					}
				}
				// If the peer can half-close while dst cannot (e.g. WebSocket
				// or REALITY), allow the reverse direction to drain an active
				// response while bounding idle connections.
				if _, srcCanHalfClose := common.Cast[N.WriteCloser](src); srcCanHalfClose {
					dstRead.peerClosed.Store(true)
					if setIdleDeadline(dst, dstRead) {
						return
					}
				}
				_ = dst.Close()
				return
			}
		}
	}
	var relay sync.WaitGroup
	relay.Go(func() { copyHalf(client, &clientRead, upstream, upstream, &upstreamRead) })
	copyHalf(upstream, &upstreamRead, client, clientInput, &clientRead)
	relay.Wait()
}
