package outbound

import (
	"context"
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
	endpoint  string
	client    *vless.Client
	tlsConfig tls.Config
}

func newVLESS(ctx context.Context, node subscription.Node) (Dialer, error) {
	client, err := vless.NewClient(node.UUID, node.Flow, logger.NOP())
	if err != nil {
		return nil, fmt.Errorf("outbound: vless %s: %w", node.Label(), err)
	}
	d := &vlessDialer{endpoint: node.Endpoint(), client: client}
	switch node.Security {
	case "":
		if node.Flow != "" {
			// XTLS Vision splices into the TLS record layer; without TLS there
			// is nothing for it to splice into.
			return nil, fmt.Errorf("outbound: vless %s: flow %q requires TLS or REALITY", node.Label(), node.Flow)
		}
	case "reality":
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

func (d *vlessDialer) DialTCP(ctx context.Context, dst M.Socksaddr) (net.Conn, error) {
	return openStream(ctx, d.endpoint, func(raw net.Conn) (net.Conn, error) {
		conn, err := d.handshake(ctx, raw)
		if err != nil {
			return nil, err
		}
		return d.client.DialConn(conn, dst)
	})
}

func (d *vlessDialer) DialUDP(ctx context.Context, dst M.Socksaddr) (net.PacketConn, error) {
	return openStream(ctx, d.endpoint, func(raw net.Conn) (net.PacketConn, error) {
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
