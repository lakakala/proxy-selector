package tproxy

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"strconv"
	"sync"
	"time"

	M "github.com/sagernet/sing/common/metadata"
	"golang.org/x/sys/unix"

	"proxy-selector/internal/forward"
)

const (
	maxUDPFlows           = 1024
	maxQueuedUDPDatagrams = 8
	udpBufferSize         = 64 * 1024
)

type udpFlow struct {
	client      netip.AddrPort
	destination netip.AddrPort
}

type udpFlows struct {
	router      forward.Router
	bindReply   func(context.Context, netip.AddrPort) (net.PacketConn, error)
	idleTimeout time.Duration

	mu      sync.Mutex
	pending map[udpFlow]chan []byte
	workers sync.WaitGroup
}

func (e *endpoint) serveUDP(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	flows := udpFlows{
		router:      e.router,
		bindReply:   bindUDPReply,
		idleTimeout: e.udpIdleTimeout,
		pending:     make(map[udpFlow]chan []byte),
	}
	defer func() {
		cancel()
		flows.workers.Wait()
	}()

	payload := make([]byte, udpBufferSize)
	control := make([]byte, unix.CmsgSpace(unix.SizeofSockaddrInet4)+unix.CmsgSpace(unix.SizeofSockaddrInet6))
	for {
		n, controlSize, flags, client, err := e.udp.ReadMsgUDPAddrPort(payload, control)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return fmt.Errorf("receive TPROXY UDP datagram: %w", err)
		}
		destination, err := originalDestination(control[:controlSize], flags)
		if err != nil {
			var normalized netip.AddrPort
			if client.IsValid() {
				normalized = netip.AddrPortFrom(client.Addr().Unmap(), client.Port())
			}
			e.router.LogDebug("TPROXY UDP datagram dropped", normalized, "tproxy", "error", err)
			continue
		}
		if !client.IsValid() || client.Port() == 0 {
			continue
		}
		client = netip.AddrPortFrom(client.Addr().Unmap(), client.Port())
		flows.dispatch(ctx, udpFlow{client: client, destination: destination}, payload[:n])
	}
}

func originalDestination(control []byte, flags int) (netip.AddrPort, error) {
	if flags&(unix.MSG_TRUNC|unix.MSG_CTRUNC) != 0 {
		return netip.AddrPort{}, errors.New("truncated UDP datagram or original destination data")
	}
	messages, err := unix.ParseSocketControlMessage(control)
	if err != nil {
		return netip.AddrPort{}, err
	}
	for _, message := range messages {
		var size int
		switch {
		case message.Header.Level == unix.SOL_IP && message.Header.Type == unix.IP_ORIGDSTADDR:
			size = unix.SizeofSockaddrInet4
		case message.Header.Level == unix.SOL_IPV6 && message.Header.Type == unix.IPV6_ORIGDSTADDR:
			size = unix.SizeofSockaddrInet6
		default:
			continue
		}
		if len(message.Data) < size {
			return netip.AddrPort{}, errors.New("truncated original destination address")
		}
		socket, err := unix.ParseOrigDstAddr(&message)
		if err != nil {
			return netip.AddrPort{}, err
		}
		var ip netip.Addr
		var port int
		switch address := socket.(type) {
		case *unix.SockaddrInet4:
			ip, port = netip.AddrFrom4(address.Addr), address.Port
		case *unix.SockaddrInet6:
			ip, port = netip.AddrFrom16(address.Addr).Unmap(), address.Port
			if address.ZoneId != 0 && ip.Is6() {
				ip = ip.WithZone(strconv.FormatUint(uint64(address.ZoneId), 10))
			}
		}
		if !ip.IsValid() || ip.IsUnspecified() || port == 0 {
			return netip.AddrPort{}, errors.New("invalid original destination address")
		}
		return netip.AddrPortFrom(ip, uint16(port)), nil
	}
	return netip.AddrPort{}, errors.New("missing UDP original destination address")
}

func (f *udpFlows) dispatch(ctx context.Context, flow udpFlow, payload []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	queue := f.pending[flow]
	if queue == nil {
		if len(f.pending) >= maxUDPFlows {
			return
		}
		queue = make(chan []byte, maxQueuedUDPDatagrams)
		f.pending[flow] = queue
		f.workers.Go(func() {
			err := f.forwardFlow(ctx, flow, queue)
			f.mu.Lock()
			delete(f.pending, flow)
			f.mu.Unlock()
			if err != nil && !forward.IsLogged(err) && ctx.Err() == nil {
				f.router.LogDebug("TPROXY UDP forwarding failed", flow.client, "tproxy", "destination", flow.destination.String(), "error", err)
			}
		})
	}
	// Dispatch is the only sender. The receiver can only free queue slots.
	if len(queue) < cap(queue) {
		queue <- bytes.Clone(payload)
	}
}

func (f *udpFlows) forwardFlow(parent context.Context, flow udpFlow, packets <-chan []byte) error {
	var first []byte
	select {
	case <-parent.Done():
		return nil
	case first = <-packets:
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	reply, err := f.bindReply(ctx, flow.destination)
	if err != nil {
		return fmt.Errorf("bind TPROXY UDP reply socket: %w", err)
	}
	defer reply.Close()
	destination := M.SocksaddrFromNetIP(flow.destination)
	reqCtx := forward.WithRequestMeta(ctx, forward.RequestMeta{
		Source:        flow.client,
		InputProtocol: "tproxy",
	})
	upstream, err := f.router.OpenUDP(reqCtx, destination, first)
	if errors.Is(err, forward.ErrBlackhole) {
		return nil
	}
	if err != nil {
		return err
	}
	defer upstream.Close()
	stop := context.AfterFunc(ctx, func() {
		_ = upstream.Close()
		_ = reply.Close()
	})
	defer stop()

	var activity sync.Mutex
	touch := func() error {
		activity.Lock()
		defer activity.Unlock()
		return upstream.SetReadDeadline(time.Now().Add(f.idleTimeout))
	}
	if err := touch(); err != nil {
		return err
	}
	responses := make(chan error, 1)
	go func() {
		responses <- relayReplies(ctx, upstream, reply, net.UDPAddrFromAddrPort(flow.client), touch)
		cancel()
	}()
	sendErr := relayPackets(ctx, upstream, destination, packets, touch)
	cancel()
	replyErr := <-responses
	if sendErr != nil {
		return sendErr
	}
	return replyErr
}

func relayPackets(ctx context.Context, upstream net.PacketConn, destination M.Socksaddr, packets <-chan []byte, touch func() error) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case payload := <-packets:
			if err := forward.SendUDP(ctx, upstream, destination, payload); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
			if err := touch(); err != nil {
				return err
			}
		}
	}
}

func relayReplies(ctx context.Context, upstream, reply net.PacketConn, client *net.UDPAddr, touch func() error) error {
	payload := make([]byte, udpBufferSize)
	for {
		n, _, err := upstream.ReadFrom(payload)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, os.ErrDeadlineExceeded) {
				return nil
			}
			return err
		}
		if err := forward.SendUDP(ctx, reply, client, payload[:n]); err != nil {
			return err
		}
		if err := touch(); err != nil {
			return err
		}
	}
}
