// Package frpinput embeds an frpc client tunnel to expose proxy-selector inputs via a remote frps.
package frpinput

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/fatedier/frp/pkg/config/types"

	"proxy-selector/internal/input"
)

// Config holds the frpc connection and TCP proxy registration settings for an frp-backed input.
type Config struct {
	Server     string          `yaml:"server"`
	Token      string          `yaml:"token"`
	User       string          `yaml:"user"`
	ProxyName  string          `yaml:"proxy_name"`
	RemotePort int             `yaml:"remote_port"`
	Transport  TransportConfig `yaml:"transport"`
}

// TransportConfig configures the frpc-to-frps transport and proxy stream features.
type TransportConfig struct {
	Protocol                string        `yaml:"protocol"`
	TCPMux                  *bool         `yaml:"tcp_mux"`
	TCPMuxKeepaliveInterval time.Duration `yaml:"tcp_mux_keepalive_interval"`
	PoolCount               int           `yaml:"pool_count"`
	DialServerTimeout       time.Duration `yaml:"dial_server_timeout"`
	DialServerKeepalive     time.Duration `yaml:"dial_server_keepalive"`
	HeartbeatInterval       time.Duration `yaml:"heartbeat_interval"`
	HeartbeatTimeout        time.Duration `yaml:"heartbeat_timeout"`
	UseEncryption           bool          `yaml:"use_encryption"`
	UseCompression          bool          `yaml:"use_compression"`
	BandwidthLimit          string        `yaml:"bandwidth_limit"`
	BandwidthLimitMode      string        `yaml:"bandwidth_limit_mode"`
	TLS                     TLSConfig     `yaml:"tls"`
}

// TLSConfig configures TLS between frpc and frps.
type TLSConfig struct {
	Enable                    *bool  `yaml:"enable"`
	ServerName                string `yaml:"server_name"`
	CertFile                  string `yaml:"cert_file"`
	KeyFile                   string `yaml:"key_file"`
	TrustedCAFile             string `yaml:"trusted_ca_file"`
	DisableCustomTLSFirstByte *bool  `yaml:"disable_custom_tls_first_byte"`
}

// ConfigProvider is implemented by input.Options backed by an frpinput.Config so
// config loading can resolve TLS file paths and check cross-input conflicts generically.
type ConfigProvider interface {
	FRPConfig() (Config, string)
	WithFRPConfig(Config) input.Options
}

func DefaultConfig() Config {
	return Config{
		Transport: TransportConfig{
			Protocol: "tcp",
			TCPMux:   boolPtr(true),
			TLS: TLSConfig{
				Enable:                    boolPtr(true),
				DisableCustomTLSFirstByte: boolPtr(true),
			},
		},
	}
}

func boolPtr(v bool) *bool { return &v }

func (t TransportConfig) EffectiveProtocol() string {
	if t.Protocol == "" {
		return "tcp"
	}
	return t.Protocol
}

func (t TransportConfig) TCPMuxEnabled() bool {
	return t.TCPMux == nil || *t.TCPMux
}

func (t TLSConfig) Enabled() bool {
	return t.Enable == nil || *t.Enable
}

func (t TLSConfig) DisableCustomTLSFirstByteEnabled() bool {
	return t.DisableCustomTLSFirstByte == nil || *t.DisableCustomTLSFirstByte
}

func (c Config) EffectiveProxyName(defaultPrefix string) string {
	if c.ProxyName != "" {
		return c.ProxyName
	}
	if defaultPrefix == "" {
		defaultPrefix = "proxy"
	}
	return fmt.Sprintf("%s-%d", defaultPrefix, c.RemotePort)
}

func (c Config) FullProxyName(defaultPrefix string) string {
	name := c.EffectiveProxyName(defaultPrefix)
	if c.User != "" {
		return c.User + "." + name
	}
	return name
}

func (c Config) ListenAddress(defaultPrefix string) string {
	return fmt.Sprintf("frp://%s/%s->:%d", c.Server, c.FullProxyName(defaultPrefix), c.RemotePort)
}

func (c Config) NormalizedServer() (string, error) {
	host, port, err := parseServerAddress(c.Server, "frp.server")
	if err != nil {
		return "", err
	}
	return net.JoinHostPort(host, strconv.Itoa(port)), nil
}

func (c Config) ResolvePaths(baseDir string) (Config, error) {
	out := c
	var err error
	if out.Transport.TLS.CertFile, err = resolvePath(baseDir, out.Transport.TLS.CertFile); err != nil {
		return Config{}, fmt.Errorf("resolve tls.cert_file: %w", err)
	}
	if out.Transport.TLS.KeyFile, err = resolvePath(baseDir, out.Transport.TLS.KeyFile); err != nil {
		return Config{}, fmt.Errorf("resolve tls.key_file: %w", err)
	}
	if out.Transport.TLS.TrustedCAFile, err = resolvePath(baseDir, out.Transport.TLS.TrustedCAFile); err != nil {
		return Config{}, fmt.Errorf("resolve tls.trusted_ca_file: %w", err)
	}
	return out, nil
}

func resolvePath(baseDir, path string) (string, error) {
	if path == "" || filepath.IsAbs(path) {
		return path, nil
	}
	return filepath.Abs(filepath.Join(baseDir, path))
}

func (c Config) Validate(prefix string) error {
	if prefix == "" {
		prefix = "frp"
	}
	if _, _, err := parseServerAddress(c.Server, prefix+".server"); err != nil {
		return err
	}
	if c.RemotePort < 1 || c.RemotePort > 65535 {
		return fmt.Errorf("%s.remote_port must be between 1 and 65535", prefix)
	}
	if c.User != "" && hasControlOrSpace(c.User) {
		return fmt.Errorf("%s.user must not contain whitespace or control characters", prefix)
	}
	if c.ProxyName != "" && hasControlOrSpace(c.ProxyName) {
		return fmt.Errorf("%s.proxy_name must not contain whitespace or control characters", prefix)
	}
	if err := c.Transport.validate(prefix + ".transport"); err != nil {
		return err
	}
	return nil
}

func (t TransportConfig) validate(prefix string) error {
	protocol := t.EffectiveProtocol()
	switch protocol {
	case "tcp", "kcp", "quic", "websocket", "wss":
	default:
		return fmt.Errorf("%s.protocol must be one of tcp, kcp, quic, websocket, or wss", prefix)
	}
	if t.PoolCount < 0 {
		return fmt.Errorf("%s.pool_count must be non-negative", prefix)
	}
	for _, field := range []struct {
		name  string
		value time.Duration
	}{
		{"tcp_mux_keepalive_interval", t.TCPMuxKeepaliveInterval},
		{"dial_server_timeout", t.DialServerTimeout},
		{"dial_server_keepalive", t.DialServerKeepalive},
		{"heartbeat_interval", t.HeartbeatInterval},
		{"heartbeat_timeout", t.HeartbeatTimeout},
	} {
		if err := validateWholeSeconds(prefix+"."+field.name, field.value); err != nil {
			return err
		}
	}
	if t.HeartbeatInterval > 0 && t.HeartbeatTimeout > 0 && t.HeartbeatTimeout < t.HeartbeatInterval {
		return fmt.Errorf("%s.heartbeat_timeout must be greater than or equal to %s.heartbeat_interval", prefix, prefix)
	}
	if t.BandwidthLimit != "" {
		qty, err := types.NewBandwidthQuantity(t.BandwidthLimit)
		if err != nil || qty.Bytes() <= 0 {
			return fmt.Errorf("%s.bandwidth_limit must be a positive quantity with KB or MB unit (for example 500KB or 2MB)", prefix)
		}
	}
	if t.BandwidthLimitMode != "" {
		if t.BandwidthLimit == "" {
			return fmt.Errorf("%s.bandwidth_limit_mode requires %s.bandwidth_limit", prefix, prefix)
		}
		switch t.BandwidthLimitMode {
		case types.BandwidthLimitModeClient, types.BandwidthLimitModeServer:
		default:
			return fmt.Errorf("%s.bandwidth_limit_mode must be %q or %q", prefix, types.BandwidthLimitModeClient, types.BandwidthLimitModeServer)
		}
	}
	return t.TLS.validate(prefix+".tls", protocol)
}

func (t TLSConfig) validate(prefix, protocol string) error {
	enabled := t.Enabled()
	if protocol == "wss" && !enabled {
		return fmt.Errorf("%s.enable cannot be false when transport.protocol is wss", prefix)
	}
	if !enabled {
		if t.ServerName != "" || t.CertFile != "" || t.KeyFile != "" || t.TrustedCAFile != "" {
			return fmt.Errorf("%s options server_name, cert_file, key_file, and trusted_ca_file require %s.enable to be true", prefix, prefix)
		}
		return nil
	}
	if strings.ContainsAny(t.ServerName, " \t\r\n/\x00") {
		return fmt.Errorf("%s.server_name is invalid", prefix)
	}
	if (t.CertFile == "") != (t.KeyFile == "") {
		return fmt.Errorf("%s.cert_file and %s.key_file must be set together", prefix, prefix)
	}
	return nil
}

func validateWholeSeconds(field string, d time.Duration) error {
	if d == 0 {
		return nil
	}
	if d < time.Second || d%time.Second != 0 {
		return fmt.Errorf("%s must be a positive whole number of seconds", field)
	}
	return nil
}

func parseServerAddress(raw, field string) (string, int, error) {
	host, portText, err := net.SplitHostPort(raw)
	if err != nil {
		return "", 0, fmt.Errorf("%s must be a host:port address", field)
	}
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil || port == 0 {
		return "", 0, fmt.Errorf("%s must specify a nonzero numeric port", field)
	}
	if host == "" || strings.Trim(host, ".") == "" || strings.ContainsFunc(host, func(r rune) bool {
		return r <= 0x20 || r == 0x7f || strings.ContainsRune("/@?#", r)
	}) {
		return "", 0, fmt.Errorf("%s must specify a valid host", field)
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		if ip.Zone() != "" {
			return "", 0, fmt.Errorf("%s IP address cannot include a zone", field)
		}
		ip = ip.Unmap()
		if ip.IsUnspecified() {
			return "", 0, fmt.Errorf("%s must specify a concrete host address", field)
		}
		return ip.String(), int(port), nil
	}
	if len(host) > 255 {
		return "", 0, fmt.Errorf("%s domain may contain at most 255 bytes", field)
	}
	return strings.ToLower(host), int(port), nil
}

func hasControlOrSpace(s string) bool {
	return strings.ContainsFunc(s, func(r rune) bool {
		return r <= 0x20 || r == 0x7f
	})
}

var errInvalidHandler = errors.New("frp input requires a handler factory")
