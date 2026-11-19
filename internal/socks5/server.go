// Package socks5 implements the local TCP and UDP SOCKS5 entry point.
package socks5

import (
	"bytes"
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sagernet/sing/common"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"proxy-selector/internal/outbound"
	"proxy-selector/internal/strategy"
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

	handshakeTimeout = 30 * time.Second
	dialBudget       = 15 * time.Second
	attemptTimeout   = 5 * time.Second
)

var emptyBound = M.SocksaddrFrom(netip.IPv4Unspecified(), 0)

type Config struct {
	Listen   string `yaml:"listen"`
	Username string `yaml:"username"`
	Password string `yaml:"password"`
}

func (c Config) Validate() error {
	host, port, err := net.SplitHostPort(c.Listen)
	if err != nil {
		return errors.New("socks5.listen must be a host:port address")
	}
	if _, err := strconv.ParseUint(port, 10, 16); err != nil {
		return errors.New("socks5.listen must specify a numeric port")
	}
	if (c.Username == "") != (c.Password == "") {
		return errors.New("socks5.username and socks5.password must be set together")
	}
	if len(c.Username) > 255 || len(c.Password) > 255 {
		return errors.New("SOCKS5 credentials may contain at most 255 bytes each")
	}
	ip, _ := netip.ParseAddr(host)
	if c.Username == "" && !ip.Unmap().IsLoopback() && !strings.EqualFold(host, "localhost") {
		return errors.New("non-loopback SOCKS5 listeners require username and password")
	}
	return nil
}

type Server struct {
	Config
	Strategy strategy.Strategy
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
			if err != nil && !errors.Is(err, io.EOF) && ctx.Err() == nil {
				slog.Debug("SOCKS5 request failed", "error", err)
			}
		})
	}
}

func (s *Server) handle(ctx context.Context, conn net.Conn) error {
	if err := conn.SetDeadline(time.Now().Add(handshakeTimeout)); err != nil {
		return err
	}
	if err := s.negotiate(conn); err != nil {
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
		return s.handleTCP(ctx, conn, destination)
	case udpAssociate:
		return s.handleUDP(ctx, conn)
	default:
		return writeReply(conn, replyCommand, emptyBound)
	}
}

func (s *Server) negotiate(conn net.Conn) error {
	var header [2]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return err
	}
	if header[0] != version5 {
		return errors.New("invalid SOCKS5 greeting version")
	}
	methods := make([]byte, header[1])
	if _, err := io.ReadFull(conn, methods); err != nil {
		return err
	}
	want := byte(noAuth)
	if s.Username != "" {
		want = userPassword
	}
	if !bytes.Contains(methods, []byte{want}) {
		_, _ = conn.Write([]byte{version5, noMethods})
		return errors.New("no acceptable SOCKS5 authentication method")
	}
	if _, err := conn.Write([]byte{version5, want}); err != nil {
		return err
	}
	if want == userPassword {
		return s.authenticate(conn)
	}
	return nil
}

func (s *Server) authenticate(conn net.Conn) error {
	var header [2]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return err
	}
	if header[0] != authVersion {
		return errors.New("invalid SOCKS5 authentication version")
	}
	user := make([]byte, header[1])
	if _, err := io.ReadFull(conn, user); err != nil {
		return err
	}
	var length [1]byte
	if _, err := io.ReadFull(conn, length[:]); err != nil {
		return err
	}
	password := make([]byte, length[0])
	if _, err := io.ReadFull(conn, password); err != nil {
		return err
	}
	userOK := subtle.ConstantTimeCompare(user, []byte(s.Username))
	passwordOK := subtle.ConstantTimeCompare(password, []byte(s.Password))
	if userOK&passwordOK != 1 {
		_, _ = conn.Write([]byte{authVersion, 1})
		return errors.New("SOCKS5 authentication failed")
	}
	_, err := conn.Write([]byte{authVersion, 0})
	return err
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

func (s *Server) handleTCP(ctx context.Context, client net.Conn, dst M.Socksaddr) error {
	selection := s.Strategy.Select(strategy.Request{Protocol: strategy.TCP, Host: dst.AddrString()})
	upstream, err := tryNodes(ctx, selection, func(ctx context.Context, node outbound.Dialer) (net.Conn, error) {
		return node.DialTCP(ctx, dst)
	})
	if err != nil {
		if replyErr := writeReply(client, replyFailure, emptyBound); replyErr != nil {
			return replyErr
		}
		return err
	}
	defer upstream.Close()
	stop := context.AfterFunc(ctx, func() { _ = upstream.Close() })
	defer stop()
	if err := writeReply(client, replySuccess, emptyBound); err != nil {
		return err
	}
	if err := client.SetDeadline(time.Time{}); err != nil {
		return err
	}
	var relay sync.WaitGroup
	relay.Go(func() { copyHalf(client, upstream) })
	copyHalf(upstream, client)
	relay.Wait()
	return nil
}

func copyHalf(dst, src net.Conn) {
	if _, err := io.Copy(dst, src); err != nil {
		_ = dst.Close()
		_ = src.Close()
		return
	}
	if half, ok := common.Cast[N.WriteCloser](dst); ok && half.CloseWrite() == nil {
		return
	}
	_ = dst.Close()
}

func tryNodes[T io.Closer](ctx context.Context, selection strategy.Selection,
	open func(context.Context, outbound.Dialer) (T, error),
) (T, error) {
	ctx, cancel := context.WithTimeout(ctx, dialBudget)
	defer cancel()
	var zero T
	var lastErr error
	for _, candidate := range selection.Candidates {
		if ctx.Err() != nil {
			break
		}
		attempt, cancel := context.WithTimeout(ctx, attemptTimeout)
		conn, err := open(attempt, candidate.Node.Dialer)
		cancel()
		if err != nil {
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
