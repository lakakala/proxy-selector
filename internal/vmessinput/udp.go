package vmessinput

import (
	"bytes"
	"context"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"proxy-selector/internal/forward"
)

const (
	maxUDPPaths           = 1024
	maxQueuedUDPDatagrams = 8
	udpBufferSize         = 64 * 1024
)

func (h *vmessHandler) NewPacketConnectionEx(ctx context.Context, conn N.PacketConn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	if !h.admit() {
		_ = conn.Close()
		if onClose != nil {
			onClose(h.ctx.Err())
		}
		return
	}
	defer h.workers.Done()
	clearHandshake(ctx)

	sessionCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(sessionCtx, func() { _ = conn.Close() })

	var timerMu sync.Mutex
	idleTimer := time.AfterFunc(h.udpIdleTimeout, cancel)
	touchSession := func() {
		timerMu.Lock()
		if sessionCtx.Err() == nil {
			idleTimer.Reset(h.udpIdleTimeout)
		}
		timerMu.Unlock()
	}

	relay := &udpRelay{
		client:      conn,
		source:      forward.SourceFromSocksaddr(source),
		router:      h.router,
		idleTimeout: h.udpIdleTimeout,
		touch:       touchSession,
		pending:     make(map[M.Socksaddr]chan []byte),
	}
	if pc, ok := conn.(net.PacketConn); ok {
		relay.writeTo = pc
	}

	defer func() {
		cancel()
		timerMu.Lock()
		idleTimer.Stop()
		timerMu.Unlock()
		stop()
		_ = conn.Close()
		relay.workers.Wait()
		if onClose != nil {
			onClose(nil)
		}
	}()

	defaultDst := destination.Unwrap()
	packet := buf.NewSize(udpBufferSize)
	defer packet.Release()

	for {
		packet.Reset()
		dst, err := conn.ReadPacket(packet)
		if err != nil {
			if sessionCtx.Err() == nil {
				h.router.LogDebug("VMess UDP read ended", relay.source, "vmess", "error", err)
			}
			return
		}
		touchSession()
		if !dst.IsValid() {
			dst = defaultDst
		}
		dst = dst.Unwrap()
		if !dst.IsValid() || dst.Port == 0 {
			continue
		}
		relay.dispatch(sessionCtx, dst, packet.Bytes())
	}
}

type udpRelay struct {
	client      N.PacketConn
	writeTo     net.PacketConn
	source      netip.AddrPort
	router      forward.Router
	idleTimeout time.Duration
	touch       func()

	writeMu sync.Mutex
	mu      sync.Mutex
	pending map[M.Socksaddr]chan []byte
	workers sync.WaitGroup
}

func (r *udpRelay) dispatch(ctx context.Context, dst M.Socksaddr, payload []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	queue := r.pending[dst]
	if queue == nil {
		if len(r.pending) >= maxUDPPaths {
			return
		}
		queue = make(chan []byte, maxQueuedUDPDatagrams)
		r.pending[dst] = queue
		r.workers.Go(func() {
			r.forwardPath(ctx, dst, queue)
			r.mu.Lock()
			delete(r.pending, dst)
			r.mu.Unlock()
		})
	}
	if len(queue) < cap(queue) {
		queue <- bytes.Clone(payload)
	}
}

func (r *udpRelay) forwardPath(parent context.Context, dst M.Socksaddr, packets <-chan []byte) {
	var first []byte
	select {
	case <-parent.Done():
		return
	case first = <-packets:
	}

	ctx, cancel := context.WithCancel(parent)
	defer cancel()

	reqCtx := forward.WithRequestMeta(ctx, forward.RequestMeta{
		Source:        r.source,
		InputProtocol: "vmess",
	})
	upstream, err := r.router.OpenUDP(reqCtx, dst, first)
	if err != nil {
		return
	}
	defer upstream.Close()
	stop := context.AfterFunc(ctx, func() { _ = upstream.Close() })
	defer stop()

	var activity sync.Mutex
	touchPath := func() error {
		r.touch()
		activity.Lock()
		defer activity.Unlock()
		return upstream.SetReadDeadline(time.Now().Add(r.idleTimeout))
	}
	if err := touchPath(); err != nil {
		return
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		r.receive(upstream, touchPath)
		cancel()
	}()
	r.sendPackets(ctx, upstream, dst, packets, touchPath)
	cancel()
	<-done
}

func (r *udpRelay) sendPackets(ctx context.Context, upstream net.PacketConn, dst M.Socksaddr, packets <-chan []byte, touch func() error) {
	for {
		select {
		case <-ctx.Done():
			return
		case payload := <-packets:
			if err := forward.SendUDP(ctx, upstream, dst, payload); err != nil {
				return
			}
			if err := touch(); err != nil {
				return
			}
		}
	}
}

func (r *udpRelay) receive(upstream net.PacketConn, touch func() error) {
	payload := make([]byte, udpBufferSize)
	for {
		n, from, err := upstream.ReadFrom(payload)
		if err != nil {
			return
		}
		if err := touch(); err != nil {
			return
		}
		source := M.SocksaddrFromNet(from).Unwrap()
		if err := r.writeReply(payload[:n], source); err != nil {
			return
		}
	}
}

func (r *udpRelay) writeReply(payload []byte, source M.Socksaddr) error {
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	if r.writeTo != nil {
		_, err := r.writeTo.WriteTo(payload, source)
		return err
	}
	packet := buf.With(payload)
	_, err := bufio.WritePacketBuffer(r.client, packet, source)
	return err
}
