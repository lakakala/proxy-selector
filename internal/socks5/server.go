// Package socks5 implements the local TCP and UDP SOCKS5 entry point.
package socks5

import (
	"bytes"
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"sync"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/forward"
	"proxy-selector/internal/input"
)

const (
	version5     = 0x05
	noAuth       = 0x00
	userPassword = 0x02
	noMethods    = 0xff
	authVersion  = 0x01
	connect      = 0x01
	udpAssociate = 0x03
	replySuccess = 0x00
	replyFailure = 0x01
	replyCommand = 0x07
	replyAddress = 0x08
)

var emptyBound = M.SocksaddrFrom(netip.IPv4Unspecified(), 0)

type Config struct {
	Listen           string        `yaml:"listen"`
	Username         string        `yaml:"username"`
	Password         string        `yaml:"password"`
	HandshakeTimeout time.Duration `yaml:"handshake_timeout"`
	UDPIdleTimeout   time.Duration `yaml:"udp_idle_timeout"`
}

func DefaultConfig() Config {
	return Config{
		Listen:           "127.0.0.1:1080",
		HandshakeTimeout: 30 * time.Second,
		UDPIdleTimeout:   2 * time.Minute,
	}
}

func (c Config) ListenAddress() string {
	return c.Listen
}

func (c Config) Validate() error {
	if err := input.ValidateListener("socks5", c.Listen, c.Username, c.Password); err != nil {
		return err
	}
	if c.HandshakeTimeout <= 0 {
		return errors.New("socks5.handshake_timeout must be positive")
	}
	if c.UDPIdleTimeout <= 0 {
		return errors.New("socks5.udp_idle_timeout must be positive")
	}
	if len(c.Username) > 255 || len(c.Password) > 255 {
		return errors.New("SOCKS5 credentials may contain at most 255 bytes each")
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
			return fmt.Errorf("accept SOCKS5 connection: %w", err)
		}
		connections.Go(func() {
			defer conn.Close()
			stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
			defer stop()
			err := s.handle(ctx, conn)
			if err != nil && !forward.IsLogged(err) && !errors.Is(err, io.EOF) && ctx.Err() == nil {
				s.Router.LogDebug("SOCKS5 request failed", forward.SourceFromAddr(conn.RemoteAddr()), "socks5", "error", err)
			}
		})
	}
}

// HandleConn serves an already-accepted client connection through the SOCKS5 server.
func (s *Server) HandleConn(ctx context.Context, conn net.Conn) error {
	return s.handle(ctx, conn)
}

func (s *Server) handle(ctx context.Context, conn net.Conn) error {
	if err := conn.SetDeadline(time.Now().Add(s.HandshakeTimeout)); err != nil {
		return err
	}
	username, err := s.negotiate(conn)
	if err != nil {
		return err
	}
	var header [3]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return err
	}
	if header[0] != version5 || header[2] != 0 {
		return errors.New("invalid SOCKS5 request header")
	}
	destination, err := M.SocksaddrSerializer.ReadAddrPort(conn)
	if err != nil || !destination.IsValid() {
		return writeReply(conn, replyAddress, emptyBound)
	}
	switch header[1] {
	case connect:
		if destination.Port == 0 {
			return writeReply(conn, replyAddress, emptyBound)
		}
		return s.handleTCP(ctx, conn, destination, username)
	case udpAssociate:
		return s.handleUDP(ctx, conn, username)
	default:
		return writeReply(conn, replyCommand, emptyBound)
	}
}

func (s *Server) negotiate(conn net.Conn) (string, error) {
	var header [2]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return "", err
	}
	if header[0] != version5 {
		return "", errors.New("invalid SOCKS5 greeting version")
	}
	methods := make([]byte, header[1])
	if _, err := io.ReadFull(conn, methods); err != nil {
		return "", err
	}
	want := byte(noAuth)
	if s.Username != "" {
		want = userPassword
	}
	if !bytes.Contains(methods, []byte{want}) {
		_, _ = conn.Write([]byte{version5, noMethods})
		err := errors.New("no acceptable SOCKS5 authentication method")
		if want == userPassword {
			s.Router.LogAuthFailure(forward.SourceFromAddr(conn.RemoteAddr()), "socks5", "", "no acceptable authentication method")
			return "", forward.MarkLogged(err)
		}
		return "", err
	}
	if _, err := conn.Write([]byte{version5, want}); err != nil {
		return "", err
	}
	if want == userPassword {
		return s.authenticate(conn)
	}
	return "", nil
}

func (s *Server) authenticate(conn net.Conn) (string, error) {
	var header [2]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return "", err
	}
	if header[0] != authVersion {
		return "", errors.New("invalid SOCKS5 authentication version")
	}
	user := make([]byte, header[1])
	if _, err := io.ReadFull(conn, user); err != nil {
		return "", err
	}
	var length [1]byte
	if _, err := io.ReadFull(conn, length[:]); err != nil {
		return "", err
	}
	password := make([]byte, length[0])
	if _, err := io.ReadFull(conn, password); err != nil {
		return "", err
	}
	userOK := subtle.ConstantTimeCompare(user, []byte(s.Username))
	passwordOK := subtle.ConstantTimeCompare(password, []byte(s.Password))
	if userOK&passwordOK != 1 {
		_, _ = conn.Write([]byte{authVersion, 1})
		s.Router.LogAuthFailure(forward.SourceFromAddr(conn.RemoteAddr()), "socks5", "", "invalid credentials")
		return "", forward.MarkLogged(errors.New("SOCKS5 authentication failed"))
	}
	if _, err := conn.Write([]byte{authVersion, 0}); err != nil {
		return "", err
	}
	return string(user), nil
}

func writeReply(w io.Writer, code byte, bound M.Socksaddr) error {
	var reply bytes.Buffer
	reply.Write([]byte{version5, code, 0})
	if err := M.SocksaddrSerializer.WriteAddrPort(&reply, bound); err != nil {
		return err
	}
	_, err := w.Write(reply.Bytes())
	return err
}

func (s *Server) handleTCP(ctx context.Context, client net.Conn, dst M.Socksaddr, username string) error {
	if err := client.SetDeadline(time.Time{}); err != nil {
		return err
	}
	reqCtx := forward.WithRequestMeta(ctx, forward.RequestMeta{
		Source:        forward.SourceFromAddr(client.RemoteAddr()),
		InputProtocol: "socks5",
		Username:      username,
	})
	upstream, err := s.Router.DialTCP(reqCtx, dst)
	if errors.Is(err, forward.ErrBlackhole) {
		return nil
	}
	if err != nil {
		_ = client.SetWriteDeadline(time.Now().Add(s.HandshakeTimeout))
		if replyErr := writeReply(client, replyFailure, emptyBound); replyErr != nil {
			return replyErr
		}
		return err
	}
	defer upstream.Close()
	if err := client.SetWriteDeadline(time.Now().Add(s.HandshakeTimeout)); err != nil {
		return err
	}
	if err := writeReply(client, replySuccess, emptyBound); err != nil {
		return err
	}
	if err := client.SetWriteDeadline(time.Time{}); err != nil {
		return err
	}
	forward.RelayTCP(ctx, client, upstream, client)
	return nil
}
