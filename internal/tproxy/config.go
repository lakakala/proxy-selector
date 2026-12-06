// Package tproxy implements the Linux transparent TCP and UDP input.
package tproxy

import (
	"errors"
	"net/netip"
	"time"
)

type Config struct {
	Listen         string        `yaml:"listen"`
	Network        string        `yaml:"network"`
	UDPIdleTimeout time.Duration `yaml:"udp_idle_timeout"`
}

func DefaultConfig() Config {
	return Config{UDPIdleTimeout: 2 * time.Minute}
}

func (c Config) ListenAddress() string { return c.Listen }

func (c Config) Validate() error {
	_, err := c.listenEndpoint()
	return err
}

func (c Config) listenEndpoint() (netip.AddrPort, error) {
	address, err := netip.ParseAddrPort(c.Listen)
	if err != nil || address.Port() == 0 {
		return netip.AddrPort{}, errors.New("tproxy.listen must specify an IP address and a nonzero port")
	}
	switch c.Network {
	case "", "tcp", "udp":
	default:
		return netip.AddrPort{}, errors.New("tproxy.network must be tcp or udp when specified")
	}
	if c.UDPIdleTimeout <= 0 {
		return netip.AddrPort{}, errors.New("tproxy.udp_idle_timeout must be positive")
	}
	return netip.AddrPortFrom(address.Addr().Unmap(), address.Port()), nil
}
