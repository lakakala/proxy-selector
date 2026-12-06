package outbound

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/sagernet/sing-box/common/tls"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-vmess/vless"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/subscription"
)

type vlessDialer struct {
	endpoint  M.Socksaddr
	client    *vless.Client
	tlsConfig tls.Config
	reality   bool
}

func newVLESS(ctx context.Context, node subscription.Node) (*vlessDialer, error) {
	client, err := vless.NewClient(node.UUID, node.Flow, logger.NOP())
	if err != nil {
		return nil, fmt.Errorf("outbound: vless %s: %w", node.Label(), err)
	}
	d := &vlessDialer{endpoint: M.ParseSocksaddrHostPort(node.Host, node.Port), client: client}
	switch node.Security {
	case "":
		if node.Flow != "" {
			// XTLS Vision splices into the TLS record layer; without TLS there
			// is nothing for it to splice into.
			return nil, fmt.Errorf("outbound: vless %s: flow %q requires TLS or REALITY", node.Label(), node.Flow)
		}
	case "reality":
		d.reality = true
		d.tlsConfig, err = tls.NewRealityClient(ctx, logger.NOP(), node.Host, realityOptions(node))
		if err != nil {
			return nil, fmt.Errorf("outbound: vless %s: reality client: %w", node.Label(), err)
		}
	case "tls":
		d.tlsConfig, err = tls.NewClient(ctx, logger.NOP(), node.Host, tlsOptions(node))
		if err != nil {
			return nil, fmt.Errorf("outbound: vless %s: tls client: %w", node.Label(), err)
		}
	default:
		return nil, fmt.Errorf("outbound: vless %s: unsupported security %q", node.Label(), node.Security)
	}
	return d, nil
}

func realityOptions(node subscription.Node) option.OutboundTLSOptions {
	return option.OutboundTLSOptions{
		Enabled:    true,
		ServerName: node.SNI,
		UTLS: &option.OutboundUTLSOptions{
			Enabled:     true,
			Fingerprint: fingerprintOrDefault(node.Fingerprint),
		},
		Reality: &option.OutboundRealityOptions{
			Enabled:   true,
			PublicKey: node.PublicKey,
			ShortID:   node.ShortID,
		},
	}
}

func tlsOptions(node subscription.Node) option.OutboundTLSOptions {
	opts := option.OutboundTLSOptions{Enabled: true, ServerName: node.SNI}
	if node.Fingerprint != "" {
		opts.UTLS = &option.OutboundUTLSOptions{Enabled: true, Fingerprint: node.Fingerprint}
	}
	return opts
}

// fingerprintOrDefault supplies a uTLS fingerprint, which REALITY requires.
func fingerprintOrDefault(fp string) string {
	if fp == "" {
		return "chrome"
	}
	return fp
}

func (d *vlessDialer) dialTCP(ctx context.Context, transport serverTransport, dst M.Socksaddr) (net.Conn, error) {
	return openStream(ctx, transport, d.endpoint, func(raw net.Conn) (net.Conn, error) {
		conn, err := d.handshake(ctx, raw)
		if err != nil {
			return nil, err
		}
		stream, err := d.client.DialConn(conn, dst)
		if err != nil {
			return nil, err
		}
		if d.reality {
			return noCloseWriteConn{Conn: stream}, nil
		}
		return stream, nil
	})
}

// sing-box's REALITY wrapper turns CloseWrite into a full Close; report
// half-close as unsupported so RelayTCP drains any in-flight response.
type noCloseWriteConn struct {
	net.Conn
}

func (noCloseWriteConn) CloseWrite() error {
	return errors.ErrUnsupported
}

func (d *vlessDialer) dialUDP(ctx context.Context, transport serverTransport, dst M.Socksaddr) (net.PacketConn, error) {
	return openStream(ctx, transport, d.endpoint, func(raw net.Conn) (net.PacketConn, error) {
		conn, err := d.handshake(ctx, raw)
		if err != nil {
			return nil, err
		}
		return d.client.DialEarlyXUDPPacketConn(conn, dst)
	})
}

func (d *vlessDialer) handshake(ctx context.Context, conn net.Conn) (net.Conn, error) {
	if d.tlsConfig == nil {
		return conn, nil
	}
	return tls.ClientHandshake(ctx, conn, d.tlsConfig.Clone())
}
