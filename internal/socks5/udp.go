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

	"proxy-selector/internal/forward"
)

const (
	maxUDPPaths           = 1024
	maxQueuedUDPDatagrams = 8
	udpBufferSize         = 64 * 1024
)

type association struct {
	socket      *net.UDPConn
	clientIP    netip.Addr
	username    string
	router      forward.Router
	idleTimeout time.Duration

	mu      sync.Mutex
	pending map[M.Socksaddr]chan []byte
	workers sync.WaitGroup
}

func (s *Server) handleUDP(ctx context.Context, control net.Conn, username string) error {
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
		socket:      socket,
		clientIP:    remote.AddrPort().Addr().Unmap(),
		username:    username,
		router:      s.Router,
		idleTimeout: s.UDPIdleTimeout,
		pending:     make(map[M.Socksaddr]chan []byte),
	}
	return assoc.forward(ctx)
}

func (a *association) forward(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer func() {
		cancel()
		_ = a.socket.Close()
		a.workers.Wait()
	}()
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
		a.dispatch(ctx, client, dst, payload)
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
	return dst.Unwrap(), packet[len(packet)-read.Len():], true
}

func (a *association) dispatch(ctx context.Context, client netip.AddrPort, dst M.Socksaddr, payload []byte) {
	a.mu.Lock()
	defer a.mu.Unlock()
	queue := a.pending[dst]
	if queue == nil {
		if len(a.pending) >= maxUDPPaths {
			return
		}
		queue = make(chan []byte, maxQueuedUDPDatagrams)
		a.pending[dst] = queue
		a.workers.Go(func() {
			a.forwardPath(ctx, client, dst, queue)
			a.mu.Lock()
			delete(a.pending, dst)
			a.mu.Unlock()
		})
	}
	// Dispatch is the only sender. The receiver can only free queue slots.
	if len(queue) < cap(queue) {
		queue <- bytes.Clone(payload)
	}
}

func (a *association) forwardPath(parent context.Context, client netip.AddrPort, dst M.Socksaddr, packets <-chan []byte) {
	var first []byte
	select {
	case <-parent.Done():
		return
	case first = <-packets:
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	reqCtx := forward.WithRequestMeta(ctx, forward.RequestMeta{
		Source:        client,
		InputProtocol: "socks5",
		Username:      a.username,
	})
	conn, err := a.router.OpenUDP(reqCtx, dst, first)
	if err != nil {
		// UDP ASSOCIATE has no per-datagram error response.
		return
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	var activity sync.Mutex
	touch := func() error {
		activity.Lock()
		defer activity.Unlock()
		return conn.SetReadDeadline(time.Now().Add(a.idleTimeout))
	}
	if err := touch(); err != nil {
		return
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		a.receive(client, conn, touch)
		cancel()
	}()
	a.sendPackets(ctx, conn, dst, packets, touch)
	cancel()
	<-done
}

func (a *association) sendPackets(ctx context.Context, conn net.PacketConn, dst M.Socksaddr, packets <-chan []byte, touch func() error) {
	for {
		select {
		case <-ctx.Done():
			return
		case payload := <-packets:
			if err := forward.SendUDP(ctx, conn, dst, payload); err != nil {
				return
			}
			if err := touch(); err != nil {
				return
			}
		}
	}
}

func (a *association) receive(client netip.AddrPort, conn net.PacketConn, touch func() error) {
	payload := make([]byte, udpBufferSize)
	var reply bytes.Buffer
	for {
		n, from, err := conn.ReadFrom(payload)
		if err != nil {
			return
		}
		if err := touch(); err != nil {
			return
		}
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
