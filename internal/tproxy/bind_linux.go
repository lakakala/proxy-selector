package tproxy

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/sagernet/sing/common/control"
	"golang.org/x/sys/unix"

	"proxy-selector/internal/forward"
	"proxy-selector/internal/input"
)

type endpoint struct {
	tcp            net.Listener
	udp            *net.UDPConn
	router         forward.Router
	udpIdleTimeout time.Duration
	close          sync.Once
	closeErr       error
}

func (c Config) Bind(ctx context.Context, router forward.Router) (input.Endpoint, error) {
	address, err := c.listenEndpoint()
	if err != nil {
		return nil, err
	}
	listen := net.ListenConfig{Control: transparentListener}
	bound, err := c.bind(ctx, router, address, listen)
	if err != nil {
		return nil, err
	}
	return bound, nil
}

func (c Config) bind(ctx context.Context, router forward.Router, address netip.AddrPort, listen net.ListenConfig) (*endpoint, error) {
	bound := &endpoint{router: router, udpIdleTimeout: c.UDPIdleTimeout}
	if c.Network != "udp" {
		tcp, err := listen.Listen(ctx, socketNetwork("tcp", address.Addr()), address.String())
		if err != nil {
			return nil, fmt.Errorf("bind TPROXY TCP socket: %w", err)
		}
		bound.tcp = tcp
	}
	if c.Network != "tcp" {
		network := socketNetwork("udp", address.Addr())
		udp, err := listen.ListenPacket(ctx, network, address.String())
		if err != nil {
			_ = bound.Close()
			return nil, fmt.Errorf("bind TPROXY UDP socket: %w", err)
		}
		bound.udp = udp.(*net.UDPConn)
		// Bind the receiving socket exclusively. Enable address reuse afterwards
		// for reply sockets whose original destination port equals our listen port.
		raw, err := bound.udp.SyscallConn()
		if err == nil {
			err = control.ReuseAddrOnly()(network, address.String(), raw)
		}
		if err != nil {
			_ = bound.Close()
			return nil, fmt.Errorf("enable TPROXY UDP address reuse: %w", err)
		}
	}
	return bound, nil
}

func (e *endpoint) Addr() net.Addr {
	if e.tcp != nil {
		return e.tcp.Addr()
	}
	return e.udp.LocalAddr()
}

func (e *endpoint) Close() error {
	e.close.Do(func() {
		var tcpErr, udpErr error
		if e.tcp != nil {
			tcpErr = e.tcp.Close()
		}
		if e.udp != nil {
			udpErr = e.udp.Close()
		}
		e.closeErr = errors.Join(tcpErr, udpErr)
	})
	return e.closeErr
}

func (e *endpoint) Serve(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(ctx, func() { _ = e.Close() })
	defer func() {
		cancel()
		stop()
		_ = e.Close()
	}()
	var workers sync.WaitGroup
	var failed sync.Once
	var firstError error
	start := func(serve func(context.Context) error) {
		workers.Go(func() {
			if err := serve(ctx); err != nil {
				failed.Do(func() {
					if ctx.Err() == nil {
						firstError = err
						cancel()
					}
				})
			}
		})
	}
	if e.tcp != nil {
		start(e.serveTCP)
	}
	if e.udp != nil {
		start(e.serveUDP)
	}
	workers.Wait()
	return firstError
}

func socketNetwork(protocol string, addr netip.Addr) string {
	if addr.Is4() {
		return protocol + "4"
	}
	return protocol + "6"
}

func transparentListener(network, _ string, socket syscall.RawConn) error {
	return control.Raw(socket, func(fd uintptr) error {
		if err := enableTransparency(int(fd), network); err != nil {
			return err
		}
		switch network {
		case "udp4":
			return unix.SetsockoptInt(int(fd), unix.SOL_IP, unix.IP_RECVORIGDSTADDR, 1)
		case "udp6":
			return unix.SetsockoptInt(int(fd), unix.SOL_IPV6, unix.IPV6_RECVORIGDSTADDR, 1)
		default:
			return nil
		}
	})
}

func enableTransparency(fd int, network string) error {
	level, option := unix.SOL_IP, unix.IP_TRANSPARENT
	if strings.HasSuffix(network, "6") {
		level, option = unix.SOL_IPV6, unix.IPV6_TRANSPARENT
	}
	if err := unix.SetsockoptInt(fd, level, option, 1); err != nil {
		if errors.Is(err, unix.EPERM) || errors.Is(err, unix.EACCES) {
			return fmt.Errorf("enable IP transparency (requires CAP_NET_ADMIN or CAP_NET_RAW): %w", err)
		}
		return fmt.Errorf("enable IP transparency: %w", err)
	}
	return nil
}

func bindUDPReply(ctx context.Context, origin netip.AddrPort) (net.PacketConn, error) {
	listen := net.ListenConfig{Control: func(network, _ string, socket syscall.RawConn) error {
		return control.Raw(socket, func(fd uintptr) error {
			if err := enableTransparency(int(fd), network); err != nil {
				return err
			}
			return unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_REUSEADDR, 1)
		})
	}}
	return listen.ListenPacket(ctx, socketNetwork("udp", origin.Addr()), origin.String())
}
