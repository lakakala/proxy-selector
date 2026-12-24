// Package frpvmess implements a VMess server entry point exposed through an embedded frpc TCP tunnel.
package frpvmess

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/gofrs/uuid/v5"

	"proxy-selector/internal/forward"
	"proxy-selector/internal/frpinput"
	"proxy-selector/internal/input"
	"proxy-selector/internal/vmessinput"
)

const defaultProxyPrefix = "vmess"

var (
	_ input.Options           = Config{}
	_ frpinput.ConfigProvider = Config{}
)

type Config struct {
	FRP              frpinput.Config `yaml:"frp"`
	UUID             string          `yaml:"uuid"`
	AlterID          int             `yaml:"alter_id"`
	HandshakeTimeout time.Duration   `yaml:"handshake_timeout"`
	UDPIdleTimeout   time.Duration   `yaml:"udp_idle_timeout"`
}

func DefaultConfig() Config {
	return Config{
		FRP:              frpinput.DefaultConfig(),
		HandshakeTimeout: 30 * time.Second,
		UDPIdleTimeout:   2 * time.Minute,
	}
}

func (c Config) ListenAddress() string {
	return c.FRP.ListenAddress(defaultProxyPrefix)
}

func (c Config) FRPConfig() (frpinput.Config, string) {
	return c.FRP, defaultProxyPrefix
}

func (c Config) WithFRPConfig(frp frpinput.Config) input.Options {
	c.FRP = frp
	return c
}

func (c Config) Validate() error {
	if err := c.FRP.Validate("frp_vmess.frp"); err != nil {
		return err
	}
	if _, err := uuid.FromString(c.UUID); err != nil {
		return errors.New("frp_vmess.uuid must be a valid UUID")
	}
	if c.AlterID < 0 || c.AlterID > 65535 {
		return errors.New("frp_vmess.alter_id must be between 0 and 65535")
	}
	if c.HandshakeTimeout <= 0 {
		return errors.New("frp_vmess.handshake_timeout must be positive")
	}
	if c.UDPIdleTimeout <= 0 {
		return errors.New("frp_vmess.udp_idle_timeout must be positive")
	}
	return nil
}

func (c Config) Bind(_ context.Context, router forward.Router) (input.Endpoint, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return frpinput.NewEndpoint(c.FRP, defaultProxyPrefix, func(ctx context.Context) (func(net.Conn), func() error, error) {
		engine, err := vmessinput.NewEngine(ctx, router, vmessinput.EngineConfig{
			UUID:             c.UUID,
			AlterID:          c.AlterID,
			HandshakeTimeout: c.HandshakeTimeout,
			UDPIdleTimeout:   c.UDPIdleTimeout,
		})
		if err != nil {
			return nil, nil, err
		}
		return engine.HandleConn, engine.Close, nil
	})
}
