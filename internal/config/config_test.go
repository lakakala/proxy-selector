package config

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDefaultConfig(t *testing.T) {
	config, err := Parse([]byte("subscription:\n  url: nodes.txt\n"))
	if err != nil {
		t.Fatal(err)
	}
	if config.StrategyName != "sticky" || config.Strategy == nil {
		t.Fatalf("expected an active sticky strategy, got %q", config.StrategyName)
	}
	if config.Subscription.Refresh != 6*time.Hour || config.SOCKS5.Listen != "127.0.0.1:1080" {
		t.Fatal("unexpected subscription or listener defaults")
	}
}

func TestStrategyOptions(t *testing.T) {
	for name, option := range map[string]string{
		"sticky":         "ttl: 3m",
		"lowest_latency": "max_latency: 300ms",
		"round_robin":    "batch_size: 2",
		"failover":       "failback_delay: 15s",
	} {
		t.Run(name, func(t *testing.T) {
			raw := "subscription:\n  url: file:///tmp/nodes.txt\nselection:\n  strategy: " + name +
				"\n  options:\n    " + option + "\n    probe:\n      interval: 30s\n      udp_dns: '[::1]:53'\n"
			config, err := Parse([]byte(raw))
			if err != nil || config.StrategyName != name || config.Strategy == nil {
				t.Fatalf("strategy = %q, error = %v", config.StrategyName, err)
			}
		})
	}
}

func TestExampleConfigs(t *testing.T) {
	for _, name := range []string{"sticky", "lowest_latency", "round_robin", "failover"} {
		t.Run(name, func(t *testing.T) {
			cfg, err := Load(filepath.Join("..", "..", "examples", name+".yaml"))
			if err != nil || cfg.StrategyName != name {
				t.Fatalf("strategy = %q, error = %v", cfg.StrategyName, err)
			}
		})
	}
}

func TestRejectInvalidConfig(t *testing.T) {
	cases := []struct {
		addition string
		errorKey string
	}{
		{"selection: {strategy: unknown}", "selection.strategy"},
		{"selection: {strategy: failover, options: {ttl: 2m}}", "ttl"},
		{"selection: {strategy: round_robin, options: {batch_size: 0}}", "batch_size"},
		{"selection: {strategy: round_robin, options: {batch_size: 1.5}}", "batch_size"},
		{"selection: {strategy: round_robin, options: {batch_size: -1}}", "batch_size"},
		{"selection: {strategy: lowest_latency, options: {max_latency: -1s}}", "max_latency"},
		{"selection: {strategy: failover, options: {failback_delay: -1s}}", "failback_delay"},
		{"selection: {options: {ttl: 0s}}", "ttl"},
		{"selection: {options: {probe: {interval: 0s}}}", "probe"},
		{"selection: {options: {probe: {timeout: -1s}}}", "probe"},
		{"selection: {options: {probe: {tcp_url: file:///tmp/probe}}}", "tcp_url"},
		{"selection: {options: {probe: {udp_dns: 1.1.1.1}}}", "udp_dns"},
		{"selection: {options: {probe: {period: 30s}}}", "period"},
		{"probe: {timeout: 1s}", "probe"},
		{"socks5: {listen: '0.0.0.0:1080'}", "non-loopback"},
		{"socks5: {username: alice}", "socks5.password"},
		{"---\nsubscription: {url: another.txt}", "single YAML document"},
	}
	for _, tc := range cases {
		t.Run(tc.addition, func(t *testing.T) {
			_, err := Parse([]byte("subscription: {url: nodes.txt}\n" + tc.addition + "\n"))
			if err == nil || !strings.Contains(err.Error(), tc.errorKey) {
				t.Fatalf("error = %v, want %q", err, tc.errorKey)
			}
		})
	}
}
