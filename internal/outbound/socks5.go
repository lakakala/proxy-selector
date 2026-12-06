package outbound

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync"

	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/protocol/socks"
	"github.com/sagernet/sing/protocol/socks/socks5"
)

type socks5Dialer struct {
	endpoint M.Socksaddr
	username string
	password string
}

func (d *socks5Dialer) dialTCP(ctx context.Context, transport serverTransport, dst M.Socksaddr) (net.Conn, error) {
	return openStream(ctx, transport, d.endpoint, func(control net.Conn) (net.Conn, error) {
		if _, err := socks.ClientHandshake5(control, socks5.CommandConnect, dst, d.username, d.password); err != nil {
			return nil, err
		}
		return control, nil
	})
}

func (d *socks5Dialer) dialUDP(ctx context.Context, transport serverTransport, _ M.Socksaddr) (net.PacketConn, error) {
	conn, err := openStream(ctx, transport, d.endpoint, func(control net.Conn) (*socks5PacketConn, error) {
		unspecified := M.SocksaddrFrom(netip.IPv4Unspecified(), 0)
		reply, err := socks.ClientHandshake5(control, socks5.CommandUDPAssociate, unspecified, d.username, d.password)
		if err != nil {
			return nil, err
		}
		relay := reply.Bind.Unwrap()
		if relay.Addr.IsUnspecified() {
			relay = d.endpoint
			if transport.previous == nil {
				relay = M.SocksaddrFromNet(control.RemoteAddr()).Unwrap()
			}
			relay.Port = reply.Bind.Port
		}
		if !relay.IsValid() || relay.Port == 0 {
			return nil, errors.New("SOCKS5 returned an invalid UDP relay address")
		}
		udp, err := transport.dialUDP(ctx, relay)
		if err != nil {
			return nil, err
		}
		return &socks5PacketConn{Conn: udp, control: control}, nil
	})
	if err != nil {
		return nil, err
	}
	go func() {
		_, _ = io.Copy(io.Discard, conn.control)
		_ = conn.Close()
	}()
	return conn, nil
}

// A UDP relay stays open for the lifetime of its TCP association. The
// net.PacketConn methods count application bytes and retain domain addresses.
type socks5PacketConn struct {
	net.Conn
	control net.Conn

	readMu   sync.Mutex
	wire     [65536]byte
	close    sync.Once
	closeErr error
}

func (c *socks5PacketConn) ReadFrom(payload []byte) (int, net.Addr, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	for {
		n, err := c.Conn.Read(c.wire[:])
		if err != nil {
			return 0, nil, err
		}
		if n < 4 || c.wire[0] != 0 || c.wire[1] != 0 || c.wire[2] != 0 {
			continue
		}
		reader := bytes.NewReader(c.wire[3:n])
		from, err := M.SocksaddrSerializer.ReadAddrPort(reader)
		if err != nil || !from.IsValid() || from.Port == 0 {
			continue
		}
		return copy(payload, c.wire[n-reader.Len():n]), from.Unwrap(), nil
	}
}

func (c *socks5PacketConn) WriteTo(payload []byte, address net.Addr) (int, error) {
	dst := M.SocksaddrFromNet(address).Unwrap()
	if !dst.IsValid() || dst.Port == 0 {
		return 0, errors.New("invalid SOCKS5 UDP destination")
	}
	packet := bytes.NewBuffer(make([]byte, 3, 3+M.SocksaddrSerializer.AddrPortLen(dst)+len(payload)))
	if err := M.SocksaddrSerializer.WriteAddrPort(packet, dst); err != nil {
		return 0, err
	}
	packet.Write(payload)
	n, err := c.Conn.Write(packet.Bytes())
	if err != nil {
		return 0, err
	}
	if n != packet.Len() {
		return 0, io.ErrShortWrite
	}
	return len(payload), nil
}

func (c *socks5PacketConn) Close() error {
	c.close.Do(func() { c.closeErr = errors.Join(c.Conn.Close(), c.control.Close()) })
	return c.closeErr
}
