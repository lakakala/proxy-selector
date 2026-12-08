// Package mixed implements a single-port SOCKS5 and HTTP forward proxy entry point.
package mixed

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/sagernet/sing/common"
	N "github.com/sagernet/sing/common/network"

	"proxy-selector/internal/forward"
	"proxy-selector/internal/httpproxy"
	"proxy-selector/internal/input"
	"proxy-selector/internal/socks5"
)

const socks5Version = 0x05

type Config struct {
	Listen            string        `yaml:"listen"`
	Username          string        `yaml:"username"`
	Password          string        `yaml:"password"`
	HandshakeTimeout  time.Duration `yaml:"handshake_timeout"`
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout"`
	UDPIdleTimeout    time.Duration `yaml:"udp_idle_timeout"`
}

func DefaultConfig() Config {
	return Config{
		Listen:            "127.0.0.1:7890",
		HandshakeTimeout:  30 * time.Second,
		ReadHeaderTimeout: 10 * time.Second,
		UDPIdleTimeout:    2 * time.Minute,
	}
}

func (c Config) ListenAddress() string {
	return c.Listen
}

func (c Config) Validate() error {
	if err := input.ValidateListener("mixed", c.Listen, c.Username, c.Password); err != nil {
		return err
	}
	if c.HandshakeTimeout <= 0 {
		return errors.New("mixed.handshake_timeout must be positive")
	}
	if c.ReadHeaderTimeout <= 0 {
		return errors.New("mixed.read_header_timeout must be positive")
	}
	if c.UDPIdleTimeout <= 0 {
		return errors.New("mixed.udp_idle_timeout must be positive")
	}
	if len(c.Username) > 255 || len(c.Password) > 255 {
		return errors.New("mixed credentials may contain at most 255 bytes each")
	}
	if strings.Contains(c.Username, ":") {
		return errors.New("mixed.username cannot contain a colon")
	}
	return nil
}

func (c Config) Bind(ctx context.Context, router forward.Router) (input.Endpoint, error) {
	server := &Server{Config: c, Router: router}
	return input.BindTCP(ctx, c.Listen, server.Serve)
}

type Server struct {
	Config
	Router forward.Router
}

func (s *Server) Serve(ctx context.Context, listener net.Listener) error {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(ctx, func() { _ = listener.Close() })

	socksServer := &socks5.Server{
		Config: socks5.Config{
			Listen:           s.Listen,
			Username:         s.Username,
			Password:         s.Password,
			HandshakeTimeout: s.HandshakeTimeout,
			UDPIdleTimeout:   s.UDPIdleTimeout,
		},
		Router: s.Router,
	}
	httpServer := &httpproxy.Server{
		Config: httpproxy.Config{
			Listen:            s.Listen,
			Username:          s.Username,
			Password:          s.Password,
			ReadHeaderTimeout: s.ReadHeaderTimeout,
		},
		Router: s.Router,
	}

	httpListener := newChanListener(listener.Addr())
	httpErrCh := make(chan error, 1)
	go func() {
		err := httpServer.Serve(ctx, httpListener)
		httpErrCh <- err
		if err != nil {
			cancel()
		}
	}()

	var workers sync.WaitGroup
	defer func() {
		cancel()
		stop()
		_ = listener.Close()
		_ = httpListener.Close()
		workers.Wait()
		<-httpErrCh
	}()

	sniffTimeout := min(s.HandshakeTimeout, s.ReadHeaderTimeout)
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("accept mixed connection: %w", err)
		}
		workers.Go(func() {
			stopConn := context.AfterFunc(ctx, func() { _ = conn.Close() })
			if err := conn.SetReadDeadline(time.Now().Add(sniffTimeout)); err != nil {
				stopConn()
				_ = conn.Close()
				return
			}
			var first [1]byte
			if _, err := io.ReadFull(conn, first[:]); err != nil {
				stopConn()
				_ = conn.Close()
				if !errors.Is(err, io.EOF) && ctx.Err() == nil {
					s.Router.LogDebug("mixed protocol sniff failed", forward.SourceFromAddr(conn.RemoteAddr()), "", "error", err)
				}
				return
			}
			if err := conn.SetReadDeadline(time.Time{}); err != nil {
				stopConn()
				_ = conn.Close()
				return
			}
			wrapped := &prefixedConn{Conn: conn, first: first[0], pending: true}
			if first[0] == socks5Version {
				defer conn.Close()
				defer stopConn()
				if err := socksServer.HandleConn(ctx, wrapped); err != nil && !forward.IsLogged(err) && !errors.Is(err, io.EOF) && ctx.Err() == nil {
					s.Router.LogDebug("mixed SOCKS5 request failed", forward.SourceFromAddr(conn.RemoteAddr()), "socks5", "error", err)
				}
				return
			}
			// Hand ownership to httpproxy.Server, which manages cancellation and closing.
			stopConn()
			if !httpListener.enqueue(ctx, wrapped) {
				_ = wrapped.Close()
			}
		})
	}
}

type prefixedConn struct {
	net.Conn
	first   byte
	pending bool
}

func (c *prefixedConn) Read(p []byte) (int, error) {
	if !c.pending || len(p) == 0 {
		return c.Conn.Read(p)
	}
	p[0] = c.first
	c.pending = false
	return 1, nil
}

func (c *prefixedConn) CloseWrite() error {
	if half, ok := common.Cast[N.WriteCloser](c.Conn); ok {
		return half.CloseWrite()
	}
	return errors.ErrUnsupported
}

func (c *prefixedConn) Upstream() any {
	return c.Conn
}

type chanListener struct {
	addr   net.Addr
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newChanListener(addr net.Addr) *chanListener {
	return &chanListener{
		addr:   addr,
		conns:  make(chan net.Conn),
		closed: make(chan struct{}),
	}
}

func (l *chanListener) enqueue(ctx context.Context, conn net.Conn) bool {
	select {
	case l.conns <- conn:
		return true
	case <-l.closed:
		return false
	case <-ctx.Done():
		return false
	}
}

func (l *chanListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.conns:
		return conn, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *chanListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *chanListener) Addr() net.Addr {
	return l.addr
}
