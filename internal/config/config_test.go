package config

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"proxy-selector/internal/frpinput"
	"proxy-selector/internal/frpvmess"
	"proxy-selector/internal/httpproxy"
	"proxy-selector/internal/mixed"
	"proxy-selector/internal/socks5"
	"proxy-selector/internal/speedtest"
	"proxy-selector/internal/subscription"
	"proxy-selector/internal/tcpforward"
	"proxy-selector/internal/tproxy"
	"proxy-selector/internal/vmessinput"
)

func parseTestConfig(body []byte) (Config, error) {
	return Parse(append([]byte("data: ./data\n"), body...))
}

func TestDataDirectoryIsRequired(t *testing.T) {
	for _, value := range []string{"", "data: null\n", "data: ''\n", "data: '   '\n", "data: 42\n", "data: [files]\n"} {
		t.Run(value, func(t *testing.T) {
			_, err := Parse([]byte(value + "outputs: [{type: direct}]\n"))
			if err == nil || !strings.Contains(err.Error(), "data must specify") {
				t.Fatalf("config error = %v", err)
			}
		})
	}
}

func TestAbsoluteDataDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "storage")
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, fmt.Appendf(nil, "data: %q\noutputs: [{type: direct}]\n", dir), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DataDir != dir {
		t.Fatalf("data directory = %q, want %q", cfg.DataDir, dir)
	}
}

func TestDefaultConfig(t *testing.T) {
	config, err := parseTestConfig([]byte("subscription:\n  url: https://example.test/nodes\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(config.InputGroups) != 1 {
		t.Fatalf("got %d input groups, want one", len(config.InputGroups))
	}
	group := config.InputGroups[0]
	if len(config.Outputs) != 1 || config.Outputs[0].Subscription.Refresh != 6*time.Hour ||
		config.Outputs[0].Selection != nil || !slices.Equal(group.Routers.OutputIndices(), []int{0}) || len(group.Inputs) != 1 ||
		group.Inputs[0].Type != "socks5" || group.Inputs[0].Options != socks5.DefaultConfig() {
		t.Fatal("unexpected subscription or listener defaults")
	}
}

func TestInputAndOutputConfigurations(t *testing.T) {
	cfg, err := parseTestConfig([]byte(`
inputs:
  - type: socks5
    options: {listen: '127.0.0.1:9000', username: client, password: listener-secret}
outputs:
  - type: socks5
    options: {name: fixed, server: '127.0.0.1:10080', username: fixture, password: 00123}
  - type: url
    options: {url: 'https://example.test/feed', refresh: 10m}
  - type: vmess
    options:
      server: "vmess.example.com:443"
      uuid: "00000000-0000-4000-8000-000000000001"
      tls: true
      transport: ws
  - type: url
    options: {url: https://example.test/nodes}
`))
	if err != nil {
		t.Fatal(err)
	}
	listener := socks5.DefaultConfig()
	listener.Listen = "127.0.0.1:9000"
	listener.Username = "client"
	listener.Password = "listener-secret"
	group := cfg.InputGroups[0]
	if len(group.Inputs) != 1 || group.Inputs[0].Type != "socks5" || group.Inputs[0].Options != listener {
		t.Fatal("SOCKS5 input did not retain its listener configuration")
	}
	if len(cfg.Outputs) != 5 {
		t.Fatalf("got %d outputs, want four sources and the implicit virtual output", len(cfg.Outputs))
	}
	if !slices.Equal(group.Routers.OutputIndices(), []int{4}) || !slices.Equal(cfg.Outputs[4].References, []int{0, 1, 2, 3}) {
		t.Fatalf("implicit route = %v, output sources = %v", group.Routers.OutputIndices(), cfg.Outputs[4].References)
	}
	socks := cfg.Outputs[0].Node
	if socks.Type != subscription.TypeSOCKS5 || socks.Name != "fixed" || socks.Port != 10080 || socks.Password != "00123" {
		t.Fatal("SOCKS5 options did not survive configuration decoding")
	}
	if cfg.Outputs[1].Subscription.Refresh != 10*time.Minute || cfg.Outputs[3].Subscription.Refresh != 6*time.Hour {
		t.Fatal("subscription intervals were not decoded independently")
	}
	vmess := cfg.Outputs[2].Node
	if vmess.Type != subscription.TypeVMess || !vmess.TLS || vmess.SNI != "vmess.example.com" ||
		vmess.Transport != "ws" || vmess.WSPath != "/" || vmess.WSHost != "vmess.example.com:443" ||
		vmess.Security != "auto" || vmess.AlterID != 0 {
		t.Fatal("VMess options and defaults were not applied")
	}
}

func TestStaticOnlyOutputConfiguration(t *testing.T) {
	cfg, err := parseTestConfig([]byte(`
outputs:
  - type: vmess
    options:
      server: "vmess.example.com:1080"
      uuid: "00000000-0000-4000-8000-000000000001"
`))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Outputs) != 1 || cfg.Outputs[0].Node.Transport != "tcp" || cfg.Outputs[0].Node.TLS {
		t.Fatal("static VMess output did not get its TCP defaults")
	}
}

func TestRejectInvalidOutputs(t *testing.T) {
	const vmess = "server: 'example.com:443', uuid: '00000000-0000-4000-8000-000000000001'"
	for _, test := range []struct{ body, errorText string }{
		{"outputs: []", "outputs must be a non-empty list"},
		{"outputs: null", "outputs must be a non-empty list"},
		{"outputs: [null]", "output type"},
		{"outputs: [{type: unknown}]", "unknown output type"},
		{"outputs: [{type: http}]", "unknown output type \"http\""},
		{"outputs: [{type: url, options: {url: https://example.test/nodes, refresh: 0s}}]", "refresh"},
		{"outputs: [{type: url, options: {url: https://example.test/nodes, extra: true}}]", "extra"},
		{"outputs: [{type: url, options: {url: ./nodes.txt}}]", "subscription.url must be an HTTP(S) URL"},
		{"subscription: {url: file:///tmp/nodes.txt}", "subscription.url must be an HTTP(S) URL"},
		{"outputs: [{type: socks5, options: {server: '127.0.0.1:0'}}]", "invalid port"},
		{"outputs: [{type: socks5, options: {server: '127.0.0.1:1080', username: fixture}}]", "password"},
		{"outputs: [{type: socks5, options: {server: '127.0.0.1:1080', refresh: 1s}}]", "refresh"},
		{"outputs: [{type: socks5, options: {listen: '127.0.0.1:1080'}}]", "field listen"},
		{"outputs: [{type: vmess, options: {server: 'example.com:443', uuid: invalid}}]", "valid UUID"},
		{"outputs: [{type: vmess, options: {" + vmess + ", transport: grpc}}]", "transport"},
		{"outputs: [{type: vmess, options: {" + vmess + ", ws_path: '/wire'}}]", "ws_path"},
		{"outputs: [{type: vmess, options: {" + vmess + ", security: unknown}}]", "security"},
		{"outputs: [{type: url, options: {url: https://example.test/nodes}}]\nsubscription: {url: https://example.test/old}", "outputs and top-level subscription cannot both be configured"},
	} {
		t.Run(test.errorText, func(t *testing.T) {
			_, err := parseTestConfig([]byte(test.body))
			if err == nil || !strings.Contains(err.Error(), test.errorText) {
				t.Fatalf("error = %v, want %q", err, test.errorText)
			}
		})
	}
}

func TestLegacyListKeysRequireMigration(t *testing.T) {
	_, err := parseTestConfig([]byte("inputs: [{type: url, options: {url: https://example.test/nodes}}]\noutputs: [{type: http}]\n"))
	if err == nil || !strings.Contains(err.Error(), "unknown input type \"url\"") {
		t.Fatalf("legacy list configuration error = %v", err)
	}
}

func TestInputConfigurations(t *testing.T) {
	cfg, err := parseTestConfig([]byte(`
subscription: {url: https://example.test/nodes}
inputs:
  - type: http
    options: &http_options
      listen: 127.0.0.1:0
      username: proxy
      password: 00123
      read_header_timeout: 2s
  - type: socks5
    options: {handshake_timeout: 1s, udp_idle_timeout: 3s}
  - type: http
    options:
      <<: *http_options
      read_header_timeout: 20s
`))
	if err != nil {
		t.Fatal(err)
	}
	inputs := cfg.InputGroups[0].Inputs
	if len(inputs) != 3 {
		t.Fatalf("got %d inputs, want 3", len(inputs))
	}
	first := inputs[0].Options.(httpproxy.Config)
	last := inputs[2].Options.(httpproxy.Config)
	socks := inputs[1].Options.(socks5.Config)
	if first.Listen != "127.0.0.1:0" || first.Username != "proxy" || first.Password != "00123" || first.ReadHeaderTimeout != 2*time.Second {
		t.Fatal("first HTTP input did not retain its own settings")
	}
	if socks.Listen != "127.0.0.1:1080" || socks.HandshakeTimeout != time.Second || socks.UDPIdleTimeout != 3*time.Second {
		t.Fatal("SOCKS5 input did not retain its own settings")
	}
	if last.Username != first.Username || last.Password != first.Password || last.ReadHeaderTimeout != 20*time.Second {
		t.Fatal("second HTTP input did not inherit and override the anchored settings")
	}
}

func TestLegacySOCKS5Configuration(t *testing.T) {
	cfg, err := parseTestConfig([]byte("outputs: [{type: url, options: {url: https://example.test/nodes}}]\nsocks5: {listen: '127.0.0.1:9000', username: proxy, password: 00123}\n"))
	if err != nil {
		t.Fatal(err)
	}
	want := socks5.DefaultConfig()
	want.Listen = "127.0.0.1:9000"
	want.Username = "proxy"
	want.Password = "00123"
	inputs := cfg.InputGroups[0].Inputs
	if len(inputs) != 1 || inputs[0].Options != want {
		t.Fatal("legacy SOCKS5 settings were not preserved")
	}
}

func TestHTTPInputDefaults(t *testing.T) {
	cfg, err := parseTestConfig([]byte("subscription: {url: https://example.test/nodes}\ninputs: [{type: http}]\n"))
	if err != nil {
		t.Fatal(err)
	}
	inputs := cfg.InputGroups[0].Inputs
	if len(inputs) != 1 || inputs[0].Options != httpproxy.DefaultConfig() {
		t.Fatal("unexpected HTTP input defaults")
	}
}

func TestTPROXYInputOptions(t *testing.T) {
	cfg, err := parseTestConfig([]byte(`
outputs: [{key: main, type: url, options: {url: https://example.test/nodes}}]
input_groups:
  - inputs:
      - {type: tproxy, options: {listen: '0.0.0.0:7893'}}
      - {type: tproxy, options: {listen: '[::]:7893', network: udp, udp_idle_timeout: 1m}}
    routers: [{type: all, output_key: main}]
`))
	if err != nil {
		t.Fatal(err)
	}
	inputs := cfg.InputGroups[0].Inputs
	v4 := tproxy.DefaultConfig()
	v4.Listen = "0.0.0.0:7893"
	v6 := tproxy.Config{Listen: "[::]:7893", Network: "udp", UDPIdleTimeout: time.Minute}
	if len(inputs) != 2 || inputs[0].Options != v4 || inputs[1].Options != v6 {
		t.Fatalf("unexpected TPROXY inputs: %+v", inputs)
	}
}

func TestMixedAndVMessInputOptions(t *testing.T) {
	cfg, err := parseTestConfig([]byte(`
outputs: [{key: main, type: url, options: {url: https://example.test/nodes}}]
input_groups:
  - inputs:
      - {type: mixed}
      - type: mixed
        options:
          listen: '0.0.0.0:7891'
          username: alice
          password: secret
          handshake_timeout: 15s
          read_header_timeout: 5s
          udp_idle_timeout: 1m
      - type: vmess
        options:
          uuid: '00000000-0000-4000-8000-000000000001'
      - type: vmess
        options:
          listen: '0.0.0.0:10087'
          uuid: '00000000-0000-4000-8000-000000000002'
          alter_id: 4
          handshake_timeout: 20s
          udp_idle_timeout: 90s
    routers: [{type: all, output_key: main}]
`))
	if err != nil {
		t.Fatal(err)
	}
	inputs := cfg.InputGroups[0].Inputs
	if len(inputs) != 4 {
		t.Fatalf("got %d inputs, want 4", len(inputs))
	}
	if inputs[0].Options != mixed.DefaultConfig() {
		t.Fatalf("mixed defaults = %+v, want %+v", inputs[0].Options, mixed.DefaultConfig())
	}
	wantMixed := mixed.Config{
		Listen:            "0.0.0.0:7891",
		Username:          "alice",
		Password:          "secret",
		HandshakeTimeout:  15 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
		UDPIdleTimeout:    time.Minute,
	}
	if inputs[1].Options != wantMixed {
		t.Fatalf("mixed custom = %+v, want %+v", inputs[1].Options, wantMixed)
	}
	wantVMessDefault := vmessinput.DefaultConfig()
	wantVMessDefault.UUID = "00000000-0000-4000-8000-000000000001"
	if inputs[2].Options != wantVMessDefault {
		t.Fatalf("vmess defaults = %+v, want %+v", inputs[2].Options, wantVMessDefault)
	}
	wantVMessCustom := vmessinput.Config{
		Listen:           "0.0.0.0:10087",
		UUID:             "00000000-0000-4000-8000-000000000002",
		AlterID:          4,
		HandshakeTimeout: 20 * time.Second,
		UDPIdleTimeout:   90 * time.Second,
	}
	if inputs[3].Options != wantVMessCustom {
		t.Fatalf("vmess custom = %+v, want %+v", inputs[3].Options, wantVMessCustom)
	}

	invalid := []struct {
		raw  string
		want string
	}{
		{"{type: mixed, options: {username: 'a:b', password: 'pw'}}", "colon"},
		{"{type: mixed, options: {username: 'alice'}}", "password"},
		{"{type: mixed, options: {read_header_timeout: 0s}}", "read_header_timeout"},
		{"{type: mixed, options: {unknown_opt: true}}", "unknown_opt"},
		{"{type: vmess}", "uuid"},
		{"{type: vmess, options: {uuid: 'bad-uuid'}}", "uuid"},
		{"{type: vmess, options: {uuid: '00000000-0000-4000-8000-000000000001', alter_id: -1}}", "alter_id"},
		{"{type: vmess, options: {uuid: '00000000-0000-4000-8000-000000000001', tls: true}}", "tls"},
		{"{type: vmess, options: {uuid: '00000000-0000-4000-8000-000000000001', transport: ws}}", "transport"},
	}
	for _, tc := range invalid {
		t.Run(tc.raw, func(t *testing.T) {
			_, err := parseTestConfig([]byte("outputs: [{type: direct}]\ninputs: [" + tc.raw + "]\n"))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Parse(%s) error = %v, want %q", tc.raw, err, tc.want)
			}
		})
	}
}

func TestTCPForwardInputOptions(t *testing.T) {
	cfg, err := parseTestConfig([]byte(`
outputs: [{key: main, type: url, options: {url: https://example.test/nodes}}]
input_groups:
  - inputs:
      - {type: tcp_forward, options: {listen: '127.0.0.1:2222', target: 'bastion.example.com:22'}}
      - {type: tcp_forward, options: {listen: '[::]:4443', target: '[2001:db8::10]:443'}}
    routers: [{type: all, output_key: main}]
`))
	if err != nil {
		t.Fatal(err)
	}
	inputs := cfg.InputGroups[0].Inputs
	first := tcpforward.Config{Listen: "127.0.0.1:2222", Target: "bastion.example.com:22"}
	second := tcpforward.Config{Listen: "[::]:4443", Target: "[2001:db8::10]:443"}
	if len(inputs) != 2 || inputs[0].Type != "tcp_forward" || inputs[0].Options != first || inputs[1].Options != second {
		t.Fatalf("unexpected tcp_forward inputs: %+v", inputs)
	}

	legacy, err := parseTestConfig([]byte(`
outputs: [{type: direct}]
inputs:
  - {type: tcp_forward, options: {listen: '127.0.0.1:0', target: '192.0.2.10:8080'}}
`))
	if err != nil {
		t.Fatal(err)
	}
	wantLegacy := tcpforward.Config{Listen: "127.0.0.1:0", Target: "192.0.2.10:8080"}
	if got := legacy.InputGroups[0].Inputs; len(got) != 1 || got[0].Type != "tcp_forward" || got[0].Options != wantLegacy {
		t.Fatalf("unexpected legacy tcp_forward inputs: %+v", got)
	}
}

func TestFRPVMessInputOptions(t *testing.T) {
	cfg, err := parseTestConfig([]byte(`
outputs: [{key: main, type: direct}]
input_groups:
  - inputs:
      - type: frp_vmess
        options:
          frp:
            server: 'frps.example.com:7000'
            remote_port: 10086
          uuid: '00000000-0000-4000-8000-000000000001'
      - type: frp_vmess
        options:
          frp:
            server: 'frps.example.com:7000'
            token: 'secret-token'
            user: 'edge-a'
            proxy_name: 'custom-vmess'
            remote_port: 10087
            transport:
              protocol: quic
              tcp_mux: false
              tcp_mux_keepalive_interval: 25s
              pool_count: 3
              dial_server_timeout: 5s
              dial_server_keepalive: 60s
              heartbeat_interval: 20s
              heartbeat_timeout: 60s
              use_encryption: true
              use_compression: true
              bandwidth_limit: '2MB'
              bandwidth_limit_mode: server
              tls:
                enable: true
                server_name: 'frps.example.com'
                cert_file: 'certs/client.crt'
                key_file: 'certs/client.key'
                trusted_ca_file: 'certs/ca.crt'
                disable_custom_tls_first_byte: false
          uuid: '00000000-0000-4000-8000-000000000002'
          alter_id: 4
          handshake_timeout: 20s
          udp_idle_timeout: 90s
    routers: [{type: all, output_key: main}]
`))
	if err != nil {
		t.Fatal(err)
	}
	inputs := cfg.InputGroups[0].Inputs
	if len(inputs) != 2 || inputs[0].Type != "frp_vmess" || inputs[1].Type != "frp_vmess" {
		t.Fatalf("unexpected frp_vmess inputs: %+v", inputs)
	}
	def := inputs[0].Options.(frpvmess.Config)
	if def.FRP.Server != "frps.example.com:7000" || def.FRP.RemotePort != 10086 ||
		def.FRP.Transport.EffectiveProtocol() != "tcp" || !def.FRP.Transport.TCPMuxEnabled() ||
		!def.FRP.Transport.TLS.Enabled() || !def.FRP.Transport.TLS.DisableCustomTLSFirstByteEnabled() ||
		def.HandshakeTimeout != 30*time.Second || def.UDPIdleTimeout != 2*time.Minute {
		t.Fatalf("unexpected frp_vmess defaults: %+v", def)
	}
	custom := inputs[1].Options.(frpvmess.Config)
	if custom.FRP.Token != "secret-token" || custom.FRP.User != "edge-a" || custom.FRP.ProxyName != "custom-vmess" ||
		custom.FRP.Transport.Protocol != "quic" || custom.FRP.Transport.TCPMuxEnabled() ||
		custom.FRP.Transport.PoolCount != 3 || !custom.FRP.Transport.UseEncryption || !custom.FRP.Transport.UseCompression ||
		custom.FRP.Transport.BandwidthLimit != "2MB" || custom.FRP.Transport.BandwidthLimitMode != "server" ||
		custom.FRP.Transport.TLS.DisableCustomTLSFirstByteEnabled() || custom.AlterID != 4 {
		t.Fatalf("unexpected frp_vmess custom options: %+v", custom)
	}

	// Legacy top-level inputs shorthand also accepts frp_vmess.
	legacy, err := parseTestConfig([]byte(`
outputs: [{type: direct}]
inputs:
  - type: frp_vmess
    options:
      frp: {server: '127.0.0.1:7000', remote_port: 10088}
      uuid: '00000000-0000-4000-8000-000000000001'
`))
	if err != nil {
		t.Fatal(err)
	}
	if len(legacy.InputGroups[0].Inputs) != 1 || legacy.InputGroups[0].Inputs[0].Type != "frp_vmess" {
		t.Fatalf("unexpected legacy frp_vmess inputs: %+v", legacy.InputGroups[0].Inputs)
	}

	// Relative TLS paths are resolved relative to the config file directory by Load.
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	raw := `
data: ./data
outputs: [{type: direct}]
inputs:
  - type: frp_vmess
    options:
      frp:
        server: 'frps.example.com:7000'
        remote_port: 10086
        transport:
          tls:
            cert_file: 'certs/c.crt'
            key_file: 'certs/c.key'
            trusted_ca_file: 'certs/ca.crt'
      uuid: '00000000-0000-4000-8000-000000000001'
`
	if err := os.WriteFile(cfgPath, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	loadedFRP := loaded.InputGroups[0].Inputs[0].Options.(frpvmess.Config).FRP
	if loadedFRP.Transport.TLS.CertFile != filepath.Join(dir, "certs", "c.crt") ||
		loadedFRP.Transport.TLS.KeyFile != filepath.Join(dir, "certs", "c.key") ||
		loadedFRP.Transport.TLS.TrustedCAFile != filepath.Join(dir, "certs", "ca.crt") {
		t.Fatalf("Load() did not resolve relative frp TLS paths: %+v", loadedFRP.Transport.TLS)
	}

	// Invalid schemas and cross-input duplicate checks.
	invalid := []struct {
		name string
		body string
		want string
	}{
		{
			"unknown top-level option",
			"outputs: [{type: direct}]\ninputs: [{type: frp_vmess, options: {server: 'a:7000', uuid: '00000000-0000-4000-8000-000000000001'}}]\n",
			"field server not found",
		},
		{
			"unknown frp option",
			"outputs: [{type: direct}]\ninputs: [{type: frp_vmess, options: {frp: {server: 'a:7000', remote_port: 10086, unknown_x: 1}, uuid: '00000000-0000-4000-8000-000000000001'}}]\n",
			"field unknown_x not found",
		},
		{
			"duplicate remote_port on normalized server",
			`
outputs: [{key: main, type: direct}]
input_groups:
  - inputs:
      - {type: frp_vmess, options: {frp: {server: 'FRPS.Example.com:7000', proxy_name: p1, remote_port: 10086}, uuid: '00000000-0000-4000-8000-000000000001'}}
    routers: [{type: all, output_key: main}]
  - inputs:
      - {type: frp_vmess, options: {frp: {server: 'frps.example.com:7000', proxy_name: p2, remote_port: 10086}, uuid: '00000000-0000-4000-8000-000000000001'}}
    routers: [{type: all, output_key: main}]
`,
			"duplicate frp remote_port",
		},
		{
			"duplicate full proxy_name on same server",
			`
outputs: [{key: main, type: direct}]
input_groups:
  - inputs:
      - {type: frp_vmess, options: {frp: {server: 'frps.example.com:7000', user: u1, proxy_name: shared, remote_port: 10086}, uuid: '00000000-0000-4000-8000-000000000001'}}
      - {type: frp_vmess, options: {frp: {server: 'frps.example.com:7000', user: u1, proxy_name: shared, remote_port: 10087}, uuid: '00000000-0000-4000-8000-000000000001'}}
    routers: [{type: all, output_key: main}]
`,
			"duplicate frp proxy_name",
		},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseTestConfig([]byte(tc.body))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Parse() = %v, want error containing %q", err, tc.want)
			}
		})
	}
	_ = frpinput.DefaultConfig()
}

func TestStrategyOptions(t *testing.T) {
	for name, option := range map[string]string{
		"sticky":         "ttl: 3m",
		"lowest_latency": "max_latency: 300ms",
		"round_robin":    "batch_size: 2",
		"failover":       "failback_delay: 15s",
	} {
		t.Run(name, func(t *testing.T) {
			raw := "outputs:\n  - type: url\n    options: {url: 'https://example.test/nodes'}\n    selection:\n      strategy: " + name +
				"\n      options:\n        " + option + "\n        probe:\n          interval: 30s\n          udp_dns: '[::1]:53'\n"
			cfg, err := parseTestConfig([]byte(raw))
			if err != nil {
				t.Fatal(err)
			}
			selection := cfg.Outputs[0].Selection
			if selection == nil || selection.Name != name || selection.Stage == nil {
				t.Fatalf("strategy = %+v, want an active %s", selection, name)
			}
		})
	}
}

func TestExampleConfigs(t *testing.T) {
	for name, wantStrategies := range map[string][]string{
		"sticky": {"sticky"}, "lowest_latency": {"lowest_latency"}, "round_robin": {"round_robin"},
		"failover": {"failover"}, "outputs": {"sticky"}, "inputs": {"lowest_latency", "round_robin"},
		"mihomo": {"lowest_latency", "failover"}, "detour_lowest_latency": {"lowest_latency"},
		"speedtest": {"highest_bandwidth", "lowest_latency"},
		"tproxy": nil, "tcp_forward": nil, "detour": nil, "geodata": nil, "mixed_vmess": nil, "frp_vmess": nil, "probe_server": nil,
	} {
		t.Run(name, func(t *testing.T) {
			cfg, err := Load(filepath.Join("..", "..", "examples", name+".yaml"))
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, output := range cfg.Outputs {
				if output.Selection != nil {
					names = append(names, output.Selection.Name)
				}
			}
			if !slices.Equal(names, wantStrategies) {
				t.Fatalf("output strategies = %v, want %v", names, wantStrategies)
			}
		})
	}
}

func TestMihomoProbeOptions(t *testing.T) {
	raw := `
outputs:
  - key: main
    type: url
    options: {url: 'https://example.test/nodes'}
    selection:
      strategy: lowest_latency
      options:
        max_latency: 500ms
        tolerance: 150ms
        probe:
          type: http
          interval: 0s
          timeout: 3s
          udp_dns: ''
          lazy: true
          max_failed_times: 0
          concurrency: 12
          options:
            url: 'https://www.gstatic.com/generate_204'
            method: head
            expected_status: 204
            unified_delay: true
  - key: fallback
    type: virtual
    options: {output_key: [main]}
    selection:
      strategy: failover
      options:
        probe:
          type: http
          max_failed_times: 3
          options:
            expected_status: '200/302/400-503'
input_groups:
  - inputs: [{type: socks5}]
    routers: [{type: all, output_key: fallback}]
`
	cfg, err := parseTestConfig([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Outputs[0].Selection == nil || cfg.Outputs[1].Selection == nil {
		t.Fatal("expected parsed mihomo-aligned selections")
	}
}

func TestSpeedtestProbeAndHighestBandwidthConfig(t *testing.T) {
	raw := `
outputs:
  - key: main
    type: url
    options: {url: 'https://example.test/nodes'}
    selection:
      strategy: highest_bandwidth
      options:
        max_latency: 300ms
        min_bandwidth: '25Mbps'
        tolerance: '5Mbps'
        probe:
          type: speedtest
          interval: 5m
          udp_dns: '1.1.1.1:53'
          concurrency: 6
          options:
            server: 'probe.example.com:9090'
            token: 'secret-token'
            ping_count: 5
            download_bytes: '8MiB'
            download_duration: 3s
            upload_bytes: '2MiB'
            upload_duration: 2s
            warmup_duration: 200ms
            bandwidth_concurrency: 1
            bandwidth_interval: 10m
  - key: rtt_only
    type: virtual
    options: {output_key: [main]}
    selection:
      strategy: lowest_latency
      options:
        max_latency: 200ms
        probe:
          type: speedtest
          timeout: 2s
          options:
            server: 'probe.example.com:9090'
            token: 'secret-token'
            download_bytes: 0
input_groups:
  - inputs: [{type: socks5}]
    routers: [{type: all, output_key: rtt_only}]
`
	cfg, err := parseTestConfig([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Outputs[0].Selection == nil || cfg.Outputs[0].Selection.Name != "highest_bandwidth" {
		t.Fatalf("unexpected primary selection: %+v", cfg.Outputs[0].Selection)
	}
	if cfg.Outputs[1].Selection == nil || cfg.Outputs[1].Selection.Name != "lowest_latency" {
		t.Fatalf("unexpected secondary selection: %+v", cfg.Outputs[1].Selection)
	}
}

func TestRejectInvalidOutputSelections(t *testing.T) {
	for _, test := range []struct{ selection, want string }{
		{"[{strategy: sticky}]", "cannot unmarshal !!seq"},
		{"[{strategy: sticky}, {strategy: failover}]", "cannot unmarshal !!seq"},
		{"[]", "cannot unmarshal !!seq"},
		{"{strategy: unknown}", "selection.strategy"},
		{"{strategy: failover, options: {ttl: 2m}}", "ttl"},
		{"{strategy: round_robin, options: {batch_size: 0}}", "batch_size"},
		{"{strategy: round_robin, options: {batch_size: 1.5}}", "batch_size"},
		{"{strategy: round_robin, options: {batch_size: -1}}", "batch_size"},
		{"{strategy: lowest_latency, options: {max_latency: -1s}}", "max_latency"},
		{"{strategy: lowest_latency, options: {tolerance: -1ms}}", "tolerance"},
		{"{strategy: failover, options: {failback_delay: -1s}}", "failback_delay"},
		{"{options: {ttl: 0s}}", "ttl"},
		{"{options: {probe: {interval: -1s}}}", "probe"},
		{"{options: {probe: {timeout: -1s}}}", "probe"},
		{"{options: {probe: {type: unknown}}}", "probe.type"},
		{"{options: {probe: {type: ''}}}", "probe.type"},
		{"{options: {probe: {tcp_url: 'https://example.test'}}}", "tcp_url"},
		{"{options: {probe: {method: head}}}", "method"},
		{"{options: {probe: {expected_status: 204}}}", "expected_status"},
		{"{options: {probe: {unified_delay: true}}}", "unified_delay"},
		{"{options: {probe: {type: http, options: {url: file:///tmp/probe}}}}", "url"},
		{"{options: {probe: {type: http, options: {method: post}}}}", "method"},
		{"{options: {probe: {type: http, options: {expected_status: ''}}}}", "expected_status"},
		{"{options: {probe: {type: http, options: {expected_status: 99}}}}", "expected_status"},
		{"{options: {probe: {type: http, options: {expected_status: '300-200'}}}}", "expected_status"},
		{"{options: {probe: {type: http, options: {expected_status: [200]}}}}", "expected_status"},
		{"{options: {probe: {type: http, options: {server: '1.2.3.4:9090'}}}}", "server"},
		{"{options: {probe: {type: speedtest, options: {url: 'https://example.test'}}}}", "url"},
		{"{options: {probe: {type: speedtest, options: {token: secret}}}}", "server"},
		{"{options: {probe: {type: speedtest, options: {server: '1.2.3.4:9090'}}}}", "token"},
		{"{options: {probe: {type: speedtest, options: {server: '1.2.3.4:9090', token: '   '}}}}", "token"},
		{"{options: {probe: {type: speedtest, options: {server: '1.2.3.4:9090', token: secret, ping_count: 0}}}}", "ping_count"},
		{"{options: {probe: {type: speedtest, options: {server: '1.2.3.4:9090', token: secret, bandwidth_concurrency: 0}}}}", "bandwidth_concurrency"},
		{"{options: {probe: {type: speedtest, timeout: 2s, options: {server: '1.2.3.4:9090', token: secret, download_duration: 3s}}}}", "timeout"},
		{"{strategy: highest_bandwidth, options: {probe: {type: http}}}", "highest_bandwidth"},
		{"{strategy: highest_bandwidth, options: {probe: {type: speedtest, options: {server: '1.2.3.4:9090', token: secret, download_bytes: 0}}}}", "highest_bandwidth"},
		{"{strategy: lowest_latency, options: {min_bandwidth: '10Mbps', probe: {type: http}}}", "min_bandwidth"},
		{"{strategy: lowest_latency, options: {min_bandwidth: '-5Mbps'}}", "nonnegative"},
		{"{options: {probe: {udp_dns: 1.1.1.1}}}", "udp_dns"},
		{"{options: {probe: {udp_dns: '   '}}}", "udp_dns"},
		{"{options: {probe: {max_failed_times: -1}}}", "max_failed_times"},
		{"{options: {probe: {concurrency: 0}}}", "concurrency"},
		{"{options: {probe: {concurrency: -2}}}", "concurrency"},
		{"{options: {probe: {period: 30s}}}", "period"},
	} {
		t.Run(test.selection, func(t *testing.T) {
			_, err := parseTestConfig([]byte("outputs: [{type: url, options: {url: https://example.test/nodes}, selection: " + test.selection + "}]\n"))
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %v, want %q", err, test.want)
			}
		})
	}
}

func TestNonLoopbackListenersWithoutAuth(t *testing.T) {
	cfg, err := parseTestConfig([]byte(`
subscription: {url: https://example.test/nodes}
inputs:
  - type: socks5
    options: {listen: '0.0.0.0:1080'}
  - type: http
    options: {listen: '0.0.0.0:8080'}
`))
	if err != nil {
		t.Fatal(err)
	}
	inputs := cfg.InputGroups[0].Inputs
	if len(inputs) != 2 {
		t.Fatalf("got %d inputs, want 2", len(inputs))
	}
	if got := inputs[0].Options.(socks5.Config); got.Listen != "0.0.0.0:1080" || got.Username != "" || got.Password != "" {
		t.Fatalf("unexpected socks5 options: %+v", got)
	}
	if got := inputs[1].Options.(httpproxy.Config); got.Listen != "0.0.0.0:8080" || got.Username != "" || got.Password != "" {
		t.Fatalf("unexpected http options: %+v", got)
	}
}

func TestRejectInvalidConfig(t *testing.T) {
	cases := []struct{ addition, errorKey string }{
		{"selection: {strategy: failover}", "top-level selection has moved to outputs[].selection"},
		{"selection: null", "top-level selection has moved to outputs[].selection"},
		{"probe: {timeout: 1s}", "probe"},
		{"socks5: {username: alice}", "socks5.password"},
		{"inputs: [{type: 'unknown'}]", "unknown input type"},
		{"inputs: []", "inputs must be a non-empty list"},
		{"inputs: null", "inputs must be a non-empty list"},
		{"inputs: [null]", "input type"},
		{"inputs: [{type: http, other: 1}]", "field other"},
		{"inputs: [{type: http, options: {udp_idle_timeout: 3s}}]", "udp_idle_timeout"},
		{"inputs: [{type: socks5, options: {read_header_timeout: 3s}}]", "read_header_timeout"},
		{"inputs: [{type: socks5, options: {server: '127.0.0.1:1080'}}]", "field server"},
		{"inputs: [{type: http, options: {read_header_timeout: 0s}}]", "read_header_timeout"},
		{"inputs: [{type: socks5, options: {handshake_timeout: 0s}}]", "handshake_timeout"},
		{"inputs: [{type: socks5, options: {udp_idle_timeout: -1s}}]", "udp_idle_timeout"},
		{"inputs: [{type: http, options: {listen: 'localhost:bogus'}}]", "numeric port"},
		{"inputs: [{type: http, options: {username: 'user:name', password: pass}}]", "http.username"},
		{"inputs: [{type: http, options: {username: alice}}]", "http.password"},
		{"inputs: [{type: tproxy}]", "tproxy.listen"},
		{"inputs: [{type: tproxy, options: {listen: 'localhost:7893'}}]", "tproxy.listen"},
		{"inputs: [{type: tproxy, options: {listen: '[::]:0'}}]", "tproxy.listen"},
		{"inputs: [{type: tproxy, options: {listen: '0.0.0.0:7893', network: both}}]", "tproxy.network"},
		{"inputs: [{type: tproxy, options: {listen: '0.0.0.0:7893', udp_idle_timeout: 0s}}]", "tproxy.udp_idle_timeout"},
		{"inputs: [{type: tproxy, options: {listen: '0.0.0.0:7893', username: a}}]", "field username"},
		{"inputs: [{type: tcp_forward}]", "tcp_forward.listen"},
		{"inputs: [{type: tcp_forward, options: {listen: '127.0.0.1:2222'}}]", "tcp_forward.target"},
		{"inputs: [{type: tcp_forward, options: {listen: '127.0.0.1:2222', target: 'example.com:0'}}]", "nonzero numeric port"},
		{"inputs: [{type: tcp_forward, options: {listen: '127.0.0.1:2222', target: '0.0.0.0:80'}}]", "concrete host"},
		{"inputs: [{type: tcp_forward, options: {listen: '127.0.0.1:2222', target: 'example.com:22', username: a}}]", "field username"},
		{"inputs: [{type: tcp_forward, options: {listen: '127.0.0.1:2222', server: 'example.com:22'}}]", "field server"},
		{"inputs: [{type: http}]\nsocks5: {}", "inputs and top-level socks5 cannot both be configured"},
		{"probe_server: null", "probe_server must be a mapping"},
		{"probe_server: true", "probe_server must be a mapping"},
		{"probe_server: {listen: ':9090'}", "probe_server: token must be non-empty"},
		{"probe_server: {listen: 'bad-addr', token: secret}", "probe_server: listen"},
		{"probe_server: {token: secret, unknown_opt: 1}", "field unknown_opt"},
		{"---\nsubscription: {url: https://example.test/another}", "single YAML document"},
	}
	for _, tc := range cases {
		t.Run(tc.addition, func(t *testing.T) {
			_, err := parseTestConfig([]byte("subscription: {url: https://example.test/nodes}\n" + tc.addition + "\n"))
			if err == nil || !strings.Contains(err.Error(), tc.errorKey) {
				t.Fatalf("error = %v, want %q", err, tc.errorKey)
			}
		})
	}
}

func TestPackagingDefaultConfig(t *testing.T) {
	cfg, err := Load(filepath.Join("..", "..", "packaging", "config.yaml"))
	if err != nil {
		t.Fatalf("Load(packaging/config.yaml) error = %v", err)
	}
	if cfg.DataDir != "/var/lib/proxy-selector" {
		t.Fatalf("DataDir = %q, want %q", cfg.DataDir, "/var/lib/proxy-selector")
	}
	if len(cfg.Outputs) != 1 || cfg.Outputs[0].Type != OutputDirect || cfg.Outputs[0].Key != "direct" {
		t.Fatalf("Outputs = %+v, want single direct output", cfg.Outputs)
	}
	if len(cfg.InputGroups) != 1 || len(cfg.InputGroups[0].Inputs) != 2 {
		t.Fatalf("InputGroups = %+v, want 1 group with 2 inputs", cfg.InputGroups)
	}
	gotTypes := []string{cfg.InputGroups[0].Inputs[0].Type, cfg.InputGroups[0].Inputs[1].Type}
	if !slices.Equal(gotTypes, []string{"socks5", "http"}) {
		t.Fatalf("input types = %v, want [socks5 http]", gotTypes)
	}
}

func TestDockerDefaultConfig(t *testing.T) {
	cfg, err := Load(filepath.Join("..", "..", "packaging", "docker", "config.yaml"))
	if err != nil {
		t.Fatalf("Load(packaging/docker/config.yaml) error = %v", err)
	}
	if cfg.DataDir != "/var/lib/proxy-selector" {
		t.Fatalf("DataDir = %q, want %q", cfg.DataDir, "/var/lib/proxy-selector")
	}
	if !cfg.Control.Enabled || cfg.Control.Socket != "/var/lib/proxy-selector/control.sock" {
		t.Fatalf("Control = %+v, want enabled at /var/lib/proxy-selector/control.sock", cfg.Control)
	}
	if len(cfg.Outputs) != 1 || cfg.Outputs[0].Type != OutputDirect || cfg.Outputs[0].Key != "direct" {
		t.Fatalf("Outputs = %+v, want single direct output", cfg.Outputs)
	}
	if len(cfg.InputGroups) != 1 || len(cfg.InputGroups[0].Inputs) != 2 {
		t.Fatalf("InputGroups = %+v, want 1 group with 2 inputs", cfg.InputGroups)
	}
	gotTypes := []string{cfg.InputGroups[0].Inputs[0].Type, cfg.InputGroups[0].Inputs[1].Type}
	if !slices.Equal(gotTypes, []string{"socks5", "http"}) {
		t.Fatalf("input types = %v, want [socks5 http]", gotTypes)
	}
	gotAddrs := []string{
		cfg.InputGroups[0].Inputs[0].Options.ListenAddress(),
		cfg.InputGroups[0].Inputs[1].Options.ListenAddress(),
	}
	if !slices.Equal(gotAddrs, []string{"0.0.0.0:1080", "0.0.0.0:8080"}) {
		t.Fatalf("listen addresses = %v, want [0.0.0.0:1080 0.0.0.0:8080]", gotAddrs)
	}
}

func TestProbeServerConfig(t *testing.T) {
	t.Run("standalone_defaults", func(t *testing.T) {
		cfg, err := Parse([]byte("probe_server:\n  token: my-secret\n"))
		if err != nil {
			t.Fatalf("Parse() error = %v", err)
		}
		if cfg.DataDir != "" {
			t.Fatalf("DataDir = %q, want empty", cfg.DataDir)
		}
		if len(cfg.InputGroups) != 0 || len(cfg.Outputs) != 0 {
			t.Fatalf("unexpected proxy sections: groups=%d outputs=%d", len(cfg.InputGroups), len(cfg.Outputs))
		}
		want := speedtest.DefaultServerConfig()
		want.Token = "my-secret"
		if cfg.ProbeServer == nil || *cfg.ProbeServer != want {
			t.Fatalf("ProbeServer = %+v, want %+v", cfg.ProbeServer, want)
		}
	})

	t.Run("standalone_load_and_custom_fields", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "probe.yaml")
		body := `
probe_server:
  listen: "127.0.0.1:19090"
  token: "top-secret"
  max_conns: 32
  max_download_bytes: "16MiB"
  max_download_duration: 10s
  max_upload_bytes: "8MiB"
  max_upload_duration: 5s
  max_ping_count: 20
  idle_timeout: 8s
`
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := Load(path)
		if err != nil {
			t.Fatalf("Load() error = %v", err)
		}
		if cfg.DataDir != "" {
			t.Fatalf("DataDir = %q, want empty", cfg.DataDir)
		}
		want := speedtest.ServerConfig{
			Listen:              "127.0.0.1:19090",
			Token:               "top-secret",
			MaxConns:            32,
			MaxDownloadBytes:    speedtest.ByteSize(16 << 20),
			MaxDownloadDuration: 10 * time.Second,
			MaxUploadBytes:      speedtest.ByteSize(8 << 20),
			MaxUploadDuration:   5 * time.Second,
			MaxPingCount:        20,
			IdleTimeout:         8 * time.Second,
		}
		if cfg.ProbeServer == nil || *cfg.ProbeServer != want {
			t.Fatalf("ProbeServer = %+v, want %+v", cfg.ProbeServer, want)
		}
	})

	t.Run("combined_with_proxy", func(t *testing.T) {
		cfg, err := parseTestConfig([]byte(`
probe_server:
  listen: "0.0.0.0:9090"
  token: "combo-secret"
outputs:
  - {key: direct, type: direct}
input_groups:
  - inputs: [{type: socks5, options: {listen: "127.0.0.1:1080"}}]
    routers: [{type: all, output_key: direct}]
`))
		if err != nil {
			t.Fatalf("Parse() error = %v", err)
		}
		if cfg.ProbeServer == nil || cfg.ProbeServer.Listen != "0.0.0.0:9090" || cfg.ProbeServer.Token != "combo-secret" {
			t.Fatalf("ProbeServer = %+v", cfg.ProbeServer)
		}
		if len(cfg.InputGroups) != 1 || len(cfg.Outputs) != 1 {
			t.Fatalf("unexpected proxy sections: groups=%d outputs=%d", len(cfg.InputGroups), len(cfg.Outputs))
		}
	})

	t.Run("reject_invalid_standalone", func(t *testing.T) {
		cases := []struct {
			raw  string
			want string
		}{
			{"probe_server: null\n", "probe_server must be a mapping"},
			{"probe_server: {}\n", "probe_server: token must be non-empty"},
			{"data: ''\nprobe_server: {token: s}\n", "data must specify"},
			{"probe_server: {token: s}\noutputs: [{type: direct}]\n", "data must specify"},
			{"probe_server: {token: s}\ngeodata: {output_key: main}\n", "geodata.output_key"},
			{"probe_server: {token: s, extra: 1}\n", "field extra"},
		}
		for _, tc := range cases {
			t.Run(tc.want, func(t *testing.T) {
				_, err := Parse([]byte(tc.raw))
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("Parse() error = %v, want substring %q", err, tc.want)
				}
			})
		}
	})
}
