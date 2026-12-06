package outbound

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync"

	"github.com/sagernet/sing-vmess"
	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	"golang.org/x/net/websocket"

	"proxy-selector/internal/subscription"
)

type vmessDialer struct {
	endpoint  M.Socksaddr
	client    *vmess.Client
	tlsConfig *tls.Config
	wsURL     string
	wsOrigin  string
	udpLimit  int
}

func newVMess(node subscription.Node) (*vmessDialer, error) {
	client, err := vmess.NewClient(node.UUID, node.Security, node.AlterID)
	if err != nil {
		return nil, fmt.Errorf("create VMess client: %w", err)
	}
	dialer := &vmessDialer{endpoint: M.ParseSocksaddrHostPort(node.Host, node.Port), client: client, udpLimit: vmess.WriteChunkSize}
	if node.Security == "none" {
		dialer.udpLimit = 65535
	}
	wsScheme, originScheme := "ws", "http"
	if node.TLS {
		dialer.tlsConfig = &tls.Config{ServerName: node.SNI}
		wsScheme, originScheme = "wss", "https"
	}
	if node.Transport == "ws" {
		dialer.wsURL = wsScheme + "://" + node.WSHost + node.WSPath
		dialer.wsOrigin = originScheme + "://" + node.WSHost
	}
	return dialer, nil
}

func (d *vmessDialer) dialTCP(ctx context.Context, transport serverTransport, dst M.Socksaddr) (net.Conn, error) {
	return openStream(ctx, transport, d.endpoint, func(raw net.Conn) (net.Conn, error) {
		conn, err := d.negotiate(ctx, raw)
		if err != nil {
			return nil, err
		}
		stream, err := d.client.DialConn(conn, dst)
		if err != nil {
			return nil, err
		}
		return &vmessConn{Conn: stream, transport: conn}, nil
	})
}

func (d *vmessDialer) dialUDP(ctx context.Context, transport serverTransport, dst M.Socksaddr) (net.PacketConn, error) {
	return openStream(ctx, transport, d.endpoint, func(raw net.Conn) (net.PacketConn, error) {
		conn, err := d.negotiate(ctx, raw)
		if err != nil {
			return nil, err
		}
		packets, err := d.client.DialPacketConn(conn, dst)
		if err != nil {
			return nil, err
		}
		return &vmessPacketConn{PacketConn: packets, transport: conn, limit: d.udpLimit}, nil
	})
}

func (d *vmessDialer) negotiate(ctx context.Context, raw net.Conn) (net.Conn, error) {
	conn := raw
	if d.tlsConfig != nil {
		secured := tls.Client(raw, d.tlsConfig)
		if err := secured.HandshakeContext(ctx); err != nil {
			return nil, fmt.Errorf("VMess TLS handshake: %w", err)
		}
		conn = secured
	}
	if d.wsURL == "" {
		return conn, nil
	}
	config, err := websocket.NewConfig(d.wsURL, d.wsOrigin)
	if err != nil {
		return nil, fmt.Errorf("configure VMess WebSocket: %w", err)
	}
	stream, err := websocket.NewClient(config, conn)
	if err != nil {
		return nil, fmt.Errorf("VMess WebSocket handshake: %w", err)
	}
	stream.PayloadType = websocket.BinaryFrame
	return &vmessWebSocket{Conn: stream, raw: raw}, nil
}

type vmessWebSocket struct {
	*websocket.Conn
	raw net.Conn
}

// Close interrupts both directions even if a WebSocket writer is blocked.
func (c *vmessWebSocket) Close() error {
	return c.raw.Close()
}

func (*vmessWebSocket) CloseWrite() error {
	return errors.ErrUnsupported
}

type vmessConn struct {
	net.Conn
	transport net.Conn
}

// Close tears down the transport directly so concurrent closes cannot race
// with sing-vmess's lazy response reader initialization.
func (c *vmessConn) Close() error {
	return c.transport.Close()
}

func (c *vmessConn) Upstream() any {
	return c.transport
}

type vmessPacketConn struct {
	vmess.PacketConn
	transport net.Conn
	limit     int
	readMu    sync.Mutex
	writeMu   sync.Mutex
}

// Close tears down the transport directly so concurrent closes cannot race
// with sing-vmess's lazy response reader initialization.
func (c *vmessPacketConn) Close() error {
	return c.transport.Close()
}

func (c *vmessPacketConn) ReadFrom(payload []byte) (int, net.Addr, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	// The protocol reader needs space for the whole encrypted record, even
	// when the caller supplies a buffer sized for just the UDP payload.
	packet := buf.NewSize(65536)
	defer packet.Release()
	source, err := c.PacketConn.ReadPacket(packet)
	if err != nil {
		return 0, nil, err
	}
	return copy(payload, packet.Bytes()), source, nil
}

func (c *vmessPacketConn) WriteTo(payload []byte, address net.Addr) (int, error) {
	// The codec can split larger writes into separate records. VMess UDP
	// interprets those as separate datagrams, so reject an oversized write.
	if len(payload) > c.limit {
		return 0, fmt.Errorf("VMess UDP datagram exceeds %d bytes", c.limit)
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.PacketConn.WriteTo(payload, address)
}
