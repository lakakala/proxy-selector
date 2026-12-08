// Package vmessinput implements a raw TCP single-user VMess server entry point.
package vmessinput

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/gofrs/uuid/v5"
	"github.com/sagernet/sing-vmess"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"proxy-selector/internal/forward"
	"proxy-selector/internal/input"
)

type Config struct {
	Listen           string        `yaml:"listen"`
	UUID             string        `yaml:"uuid"`
	AlterID          int           `yaml:"alter_id"`
	HandshakeTimeout time.Duration `yaml:"handshake_timeout"`
	UDPIdleTimeout   time.Duration `yaml:"udp_idle_timeout"`
}

func DefaultConfig() Config {
	return Config{
		Listen:           "127.0.0.1:10086",
		HandshakeTimeout: 30 * time.Second,
		UDPIdleTimeout:   2 * time.Minute,
	}
}

func (c Config) ListenAddress() string {
	return c.Listen
}

func (c Config) Validate() error {
	if err := input.ValidateListener("vmess", c.Listen, "", ""); err != nil {
		return err
	}
	if _, err := uuid.FromString(c.UUID); err != nil {
		return errors.New("vmess.uuid must be a valid UUID")
	}
	if c.AlterID < 0 || c.AlterID > 65535 {
		return errors.New("vmess.alter_id must be between 0 and 65535")
	}
	if c.HandshakeTimeout <= 0 {
		return errors.New("vmess.handshake_timeout must be positive")
	}
	if c.UDPIdleTimeout <= 0 {
		return errors.New("vmess.udp_idle_timeout must be positive")
	}
	return nil
}

func (c Config) Bind(ctx context.Context, router forward.Router) (input.Endpoint, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	server := &Server{Config: c, Router: router}
	return input.BindTCP(ctx, c.Listen, server.Serve)
}

type Server struct {
	Config
	Router forward.Router
}

type handshakeClearKey struct{}

func withClearHandshake(ctx context.Context, fn func()) context.Context {
	return context.WithValue(ctx, handshakeClearKey{}, fn)
}

func clearHandshake(ctx context.Context) {
	if fn, ok := ctx.Value(handshakeClearKey{}).(func()); ok && fn != nil {
		fn()
	}
}

func (s *Server) Serve(ctx context.Context, listener net.Listener) error {
	userID, err := uuid.FromString(s.UUID)
	if err != nil {
		return errors.New("vmess.uuid must be a valid UUID")
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(ctx, func() { _ = listener.Close() })

	handler := &vmessHandler{
		ctx:            ctx,
		router:         s.Router,
		udpIdleTimeout: s.UDPIdleTimeout,
	}
	service := vmess.NewService[string](handler)
	if err := service.UpdateUsers([]string{"default"}, []string{userID.String()}, []int{s.AlterID}); err != nil {
		cancel()
		stop()
		_ = listener.Close()
		return fmt.Errorf("configure VMess server users: %w", err)
	}
	if err := service.Start(); err != nil {
		cancel()
		stop()
		_ = listener.Close()
		return fmt.Errorf("start VMess server: %w", err)
	}

	var connections sync.WaitGroup
	defer func() {
		cancel()
		stop()
		_ = listener.Close()
		connections.Wait()
		handler.wait()
		_ = service.Close()
	}()

	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("accept VMess connection: %w", err)
		}
		connections.Go(func() {
			defer conn.Close()
			stopConn := context.AfterFunc(ctx, func() { _ = conn.Close() })
			defer stopConn()

			if err := conn.SetDeadline(time.Now().Add(s.HandshakeTimeout)); err != nil {
				return
			}
			var clearOnce sync.Once
			connCtx := withClearHandshake(ctx, func() {
				clearOnce.Do(func() { _ = conn.SetDeadline(time.Time{}) })
			})
			source := M.SocksaddrFromNet(conn.RemoteAddr()).Unwrap()
			err := service.NewConnection(connCtx, conn, source, nil)
			if err != nil && !forward.IsLogged(err) && !errors.Is(err, io.EOF) && ctx.Err() == nil {
				s.Router.LogDebug("VMess request failed", forward.SourceFromSocksaddr(source), "vmess", "error", err)
			}
		})
	}
}

type vmessHandler struct {
	ctx            context.Context
	router         forward.Router
	udpIdleTimeout time.Duration

	mu      sync.Mutex
	workers sync.WaitGroup
}

func (h *vmessHandler) admit() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.ctx.Err() != nil {
		return false
	}
	h.workers.Add(1)
	return true
}

func (h *vmessHandler) wait() {
	h.mu.Lock()
	h.mu.Unlock()
	h.workers.Wait()
}

func (h *vmessHandler) NewConnectionEx(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	if !h.admit() {
		_ = conn.Close()
		if onClose != nil {
			onClose(h.ctx.Err())
		}
		return
	}
	defer h.workers.Done()
	clearHandshake(ctx)

	var closeErr error
	defer func() {
		_ = conn.Close()
		if onClose != nil {
			onClose(closeErr)
		}
	}()

	dst := destination.Unwrap()
	if !dst.IsValid() || dst.Port == 0 {
		closeErr = errors.New("invalid VMess TCP destination")
		return
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	reqCtx := forward.WithRequestMeta(ctx, forward.RequestMeta{
		Source:        forward.SourceFromSocksaddr(source),
		InputProtocol: "vmess",
	})
	upstream, err := h.router.DialTCP(reqCtx, dst)
	if errors.Is(err, forward.ErrBlackhole) {
		return
	}
	if err != nil {
		closeErr = err
		return
	}
	defer upstream.Close()
	forward.RelayTCP(ctx, conn, upstream, conn)
}
