// Package tcpforward implements a local TCP port forwarding entry point.
package tcpforward

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/forward"
	"proxy-selector/internal/input"
)

type Config struct {
	Listen string `yaml:"listen"`
	Target string `yaml:"target"`
}

func DefaultConfig() Config {
	return Config{}
}

func (c Config) ListenAddress() string {
	return c.Listen
}

func (c Config) Validate() error {
	if err := input.ValidateListener("tcp_forward", c.Listen, "", ""); err != nil {
		return err
	}
	_, err := c.targetAddress()
	return err
}

func (c Config) targetAddress() (M.Socksaddr, error) {
	host, portText, err := net.SplitHostPort(c.Target)
	if err != nil {
		return M.Socksaddr{}, errors.New("tcp_forward.target must be a host:port address")
	}
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil || port == 0 {
		return M.Socksaddr{}, errors.New("tcp_forward.target must specify a nonzero numeric port")
	}
	if host == "" || strings.Trim(host, ".") == "" || strings.ContainsFunc(host, func(r rune) bool {
		return r <= 0x20 || r == 0x7f || strings.ContainsRune("/@?#", r)
	}) {
		return M.Socksaddr{}, errors.New("tcp_forward.target must specify a valid host")
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		if ip.Zone() != "" {
			return M.Socksaddr{}, errors.New("tcp_forward.target IP address cannot include a zone")
		}
		ip = ip.Unmap()
		if ip.IsUnspecified() {
			return M.Socksaddr{}, errors.New("tcp_forward.target must specify a concrete host address")
		}
		return M.SocksaddrFrom(ip, uint16(port)), nil
	}
	if len(host) > 255 {
		return M.Socksaddr{}, errors.New("tcp_forward.target domain may contain at most 255 bytes")
	}
	return M.Socksaddr{Fqdn: strings.ToLower(host), Port: uint16(port)}, nil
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

func (s *Server) Serve(ctx context.Context, listener net.Listener) error {
	target, err := s.targetAddress()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(ctx, func() { _ = listener.Close() })
	var connections sync.WaitGroup
	defer func() {
		cancel()
		stop()
		_ = listener.Close()
		connections.Wait()
	}()
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("accept TCP forward connection: %w", err)
		}
		connections.Go(func() {
			defer conn.Close()
			stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
			defer stop()
			if err := s.handle(ctx, conn, target); err != nil && !forward.IsLogged(err) && ctx.Err() == nil {
				s.Router.LogDebug("TCP forward request failed", forward.SourceFromAddr(conn.RemoteAddr()), "tcp_forward", "destination", target.String(), "error", err)
			}
		})
	}
}

func (s *Server) handle(ctx context.Context, client net.Conn, target M.Socksaddr) error {
	reqCtx := forward.WithRequestMeta(ctx, forward.RequestMeta{
		Source:        forward.SourceFromAddr(client.RemoteAddr()),
		InputProtocol: "tcp_forward",
	})
	upstream, err := s.Router.DialTCP(reqCtx, target)
	if errors.Is(err, forward.ErrBlackhole) {
		return nil
	}
	if err != nil {
		return err
	}
	defer upstream.Close()
	forward.RelayTCP(ctx, client, upstream, client)
	return nil
}
