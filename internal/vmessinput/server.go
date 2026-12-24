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

type EngineConfig struct {
	UUID             string
	AlterID          int
	HandshakeTimeout time.Duration
	UDPIdleTimeout   time.Duration
}

// Engine manages a single-user sing-vmess service capable of handling raw net.Conn
// streams accepted from either a TCP listener or an in-process tunnel such as frp.
type Engine struct {
	ctx              context.Context
	cancel           context.CancelFunc
	router           forward.Router
	handshakeTimeout time.Duration
	handler          *vmessHandler
	service          *vmess.Service[string]

	mu          sync.Mutex
	closed      bool
	connections sync.WaitGroup
	closeOnce   sync.Once
	closeErr    error
}

func NewEngine(ctx context.Context, router forward.Router, cfg EngineConfig) (*Engine, error) {
	userID, err := uuid.FromString(cfg.UUID)
	if err != nil {
		return nil, errors.New("vmess.uuid must be a valid UUID")
	}
	if cfg.AlterID < 0 || cfg.AlterID > 65535 {
		return nil, errors.New("vmess.alter_id must be between 0 and 65535")
	}
	if cfg.HandshakeTimeout <= 0 {
		return nil, errors.New("vmess.handshake_timeout must be positive")
	}
	if cfg.UDPIdleTimeout <= 0 {
		return nil, errors.New("vmess.udp_idle_timeout must be positive")
	}

	engineCtx, cancel := context.WithCancel(ctx)
	handler := &vmessHandler{
		ctx:            engineCtx,
		router:         router,
		udpIdleTimeout: cfg.UDPIdleTimeout,
	}
	service := vmess.NewService[string](handler)
	if err := service.UpdateUsers([]string{"default"}, []string{userID.String()}, []int{cfg.AlterID}); err != nil {
		cancel()
		return nil, fmt.Errorf("configure VMess server users: %w", err)
	}
	if err := service.Start(); err != nil {
		cancel()
		return nil, fmt.Errorf("start VMess server: %w", err)
	}
	return &Engine{
		ctx:              engineCtx,
		cancel:           cancel,
		router:           router,
		handshakeTimeout: cfg.HandshakeTimeout,
		handler:          handler,
		service:          service,
	}, nil
}

func (e *Engine) admitConn() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed || e.ctx.Err() != nil {
		return false
	}
	e.connections.Add(1)
	return true
}

// HandleConn synchronously serves one VMess client connection and closes it on return.
func (e *Engine) HandleConn(conn net.Conn) {
	if conn == nil {
		return
	}
	if !e.admitConn() {
		_ = conn.Close()
		return
	}
	e.serveAdmittedConn(conn)
}

// GoHandleConn admits conn synchronously and serves it on a new goroutine tracked by Close.
func (e *Engine) GoHandleConn(conn net.Conn) {
	if conn == nil {
		return
	}
	if !e.admitConn() {
		_ = conn.Close()
		return
	}
	go e.serveAdmittedConn(conn)
}

func (e *Engine) serveAdmittedConn(conn net.Conn) {
	defer e.connections.Done()
	defer conn.Close()
	stopConn := context.AfterFunc(e.ctx, func() { _ = conn.Close() })
	defer stopConn()

	if err := conn.SetDeadline(time.Now().Add(e.handshakeTimeout)); err != nil {
		return
	}
	var clearOnce sync.Once
	connCtx := withClearHandshake(e.ctx, func() {
		clearOnce.Do(func() { _ = conn.SetDeadline(time.Time{}) })
	})
	source := M.SocksaddrFromNet(conn.RemoteAddr()).Unwrap()
	err := e.service.NewConnection(connCtx, conn, source, nil)
	if err != nil && !forward.IsLogged(err) && !errors.Is(err, io.EOF) && e.ctx.Err() == nil {
		e.router.LogDebug("VMess request failed", forward.SourceFromSocksaddr(source), "vmess", "error", err)
	}
}

// Close stops accepting new connections, closes active sessions, and waits for all handlers to finish.
func (e *Engine) Close() error {
	e.closeOnce.Do(func() {
		e.mu.Lock()
		e.closed = true
		e.cancel()
		e.mu.Unlock()

		e.connections.Wait()
		e.handler.wait()
		e.closeErr = e.service.Close()
	})
	return e.closeErr
}

func (s *Server) Serve(ctx context.Context, listener net.Listener) error {
	engine, err := NewEngine(ctx, s.Router, EngineConfig{
		UUID:             s.UUID,
		AlterID:          s.AlterID,
		HandshakeTimeout: s.HandshakeTimeout,
		UDPIdleTimeout:   s.UDPIdleTimeout,
	})
	if err != nil {
		_ = listener.Close()
		return err
	}
	stop := context.AfterFunc(engine.ctx, func() { _ = listener.Close() })
	defer func() {
		stop()
		_ = listener.Close()
		_ = engine.Close()
	}()

	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("accept VMess connection: %w", err)
		}
		engine.GoHandleConn(conn)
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
