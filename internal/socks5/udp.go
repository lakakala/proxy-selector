package socks5

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/outbound"
	"proxy-selector/internal/strategy"
)

const (
	udpIdleTimeout = 2 * time.Minute
	udpBufferSize  = 64 * 1024
)

type udpPath struct {
	conn net.PacketConn
}

type association struct {
	socket   *net.UDPConn
	clientIP netip.Addr
	strategy strategy.Strategy

	mu    sync.Mutex
	paths map[M.Socksaddr]*udpPath
	reads sync.WaitGroup
}

func (s *Server) handleUDP(ctx context.Context, control net.Conn) error {
	local, localOK := control.LocalAddr().(*net.TCPAddr)
	remote, remoteOK := control.RemoteAddr().(*net.TCPAddr)
	if !localOK || !remoteOK {
		_ = writeReply(control, replyFailure, emptyBound)
		return errors.New("UDP association requires TCP control addresses")
	}
	socket, err := net.ListenUDP("udp", &net.UDPAddr{IP: local.IP, Zone: local.Zone})
	if err != nil {
		_ = writeReply(control, replyFailure, emptyBound)
		return err
	}
	defer socket.Close()
	if err := writeReply(control, replySuccess, M.SocksaddrFromNet(socket.LocalAddr()).Unwrap()); err != nil {
		return err
	}
	if err := control.SetDeadline(time.Time{}); err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(ctx, func() { _ = socket.Close() })
	controlDone := make(chan struct{})
	go func() {
		defer close(controlDone)
		_, _ = io.Copy(io.Discard, control)
		cancel()
	}()
	defer func() {
		cancel()
		stop()
		_ = control.Close()
		<-controlDone
	}()

	assoc := association{
		socket:   socket,
		clientIP: remote.AddrPort().Addr().Unmap(),
		strategy: s.Strategy,
		paths:    make(map[M.Socksaddr]*udpPath),
	}
	return assoc.forward(ctx)
}

func (a *association) forward(ctx context.Context) error {
	defer a.closePaths()
	var client netip.AddrPort
	packet := make([]byte, udpBufferSize)
	for {
		size, from, err := a.socket.ReadFromUDPAddrPort(packet)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		from = netip.AddrPortFrom(from.Addr().Unmap(), from.Port())
		if from.Addr() != a.clientIP || (client.IsValid() && from != client) {
			continue
		}
		dst, payload, valid := decodeDatagram(packet[:size])
		if !valid {
			continue
		}
		client = from
		a.send(ctx, client, dst, payload)
	}
}

func decodeDatagram(packet []byte) (M.Socksaddr, []byte, bool) {
	if len(packet) < 4 || packet[0] != 0 || packet[1] != 0 || packet[2] != 0 {
		return M.Socksaddr{}, nil, false
	}
	read := bytes.NewReader(packet[3:])
	dst, err := M.SocksaddrSerializer.ReadAddrPort(read)
	if err != nil || !dst.IsValid() || dst.Port == 0 {
		return M.Socksaddr{}, nil, false
	}
	return dst, packet[len(packet)-read.Len():], true
}

func (a *association) send(ctx context.Context, client netip.AddrPort, dst M.Socksaddr, payload []byte) {
	a.mu.Lock()
	path := a.paths[dst]
	a.mu.Unlock()
	if path != nil {
		attempt, cancel := context.WithTimeout(ctx, attemptTimeout)
		err := writeDatagram(attempt, path.conn, dst, payload)
		cancel()
		if err != nil {
			a.remove(dst, path)
		} else {
			_ = path.conn.SetReadDeadline(time.Now().Add(udpIdleTimeout))
		}
		return
	}

	selection := a.strategy.Select(strategy.Request{Protocol: strategy.UDP, Host: dst.AddrString()})
	conn, err := tryNodes(ctx, selection, func(ctx context.Context, dialer outbound.Dialer) (net.PacketConn, error) {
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
	if err != nil {
		// UDP ASSOCIATE has no per-datagram error response.
		return
	}
	path = &udpPath{conn: conn}
	if err := conn.SetReadDeadline(time.Now().Add(udpIdleTimeout)); err != nil {
		_ = conn.Close()
		return
	}
	a.mu.Lock()
	a.paths[dst] = path
	a.mu.Unlock()
	a.reads.Go(func() { a.receive(client, dst, path) })
}

func writeDatagram(ctx context.Context, conn net.PacketConn, dst M.Socksaddr, payload []byte) error {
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

func (a *association) receive(client netip.AddrPort, dst M.Socksaddr, path *udpPath) {
	defer a.remove(dst, path)
	payload := make([]byte, udpBufferSize)
	var reply bytes.Buffer
	for {
		n, from, err := path.conn.ReadFrom(payload)
		if err != nil {
			return
		}
		_ = path.conn.SetReadDeadline(time.Now().Add(udpIdleTimeout))
		source := M.SocksaddrFromNet(from).Unwrap()
		reply.Reset()
		reply.Write([]byte{0, 0, 0})
		if err := M.SocksaddrSerializer.WriteAddrPort(&reply, source); err != nil {
			continue
		}
		reply.Write(payload[:n])
		_, _ = a.socket.WriteToUDPAddrPort(reply.Bytes(), client)
	}
}

func (a *association) remove(dst M.Socksaddr, path *udpPath) {
	a.mu.Lock()
	if a.paths[dst] == path {
		delete(a.paths, dst)
	}
	a.mu.Unlock()
	_ = path.conn.Close()
}

func (a *association) closePaths() {
	_ = a.socket.Close()
	a.mu.Lock()
	for _, path := range a.paths {
		_ = path.conn.Close()
	}
	a.mu.Unlock()
	a.reads.Wait()
}
