package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseTrafficStatsConfig(t *testing.T) {
	const base = `
data: ./data
outputs:
  - key: direct
    type: direct
input_groups:
  - inputs: [{type: socks5}]
    routers: [{type: all, output_key: direct}]
`
	t.Run("disabled by default", func(t *testing.T) {
		for _, prefix := range []string{"", "traffic_stats: null\n", "traffic_stats:\n  retention_days: 7\n", "traffic_stats:\n  enabled: false\n"} {
			cfg, err := Parse([]byte(prefix + base))
			if err != nil {
				t.Fatalf("prefix %q: Parse error = %v", prefix, err)
			}
			if cfg.TrafficStats.Enabled || cfg.TrafficStats.Database != "" {
				t.Fatalf("prefix %q: TrafficStats = %+v, want disabled", prefix, cfg.TrafficStats)
			}
		}
	})

	t.Run("enabled defaults under data dir", func(t *testing.T) {
		cfg, err := Parse([]byte("traffic_stats:\n  enabled: true\n" + base))
		if err != nil {
			t.Fatal(err)
		}
		want := TrafficStatsConfig{
			Enabled:       true,
			Database:      filepath.Join("data", DefaultTrafficDatabaseName),
			RetentionDays: DefaultTrafficRetentionDays,
			FlushInterval: DefaultTrafficFlushInterval,
		}
		if cfg.TrafficStats != want {
			t.Fatalf("TrafficStats = %+v, want %+v", cfg.TrafficStats, want)
		}
	})

	t.Run("custom database resolved relative to config file and permanent retention", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "config.yaml")
		raw := "traffic_stats:\n  enabled: true\n  database: ./stats/domains.db\n  retention_days: 0\n  flush_interval: 5s\n" + base
		if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := Load(path)
		if err != nil {
			t.Fatal(err)
		}
		want := TrafficStatsConfig{
			Enabled:       true,
			Database:      filepath.Join(dir, "stats", "domains.db"),
			RetentionDays: 0,
			FlushInterval: 5 * time.Second,
		}
		if cfg.TrafficStats != want {
			t.Fatalf("TrafficStats = %+v, want %+v", cfg.TrafficStats, want)
		}
	})

	t.Run("probe_server only mode requires explicit database when enabled", func(t *testing.T) {
		const probeOnly = `
probe_server:
  listen: "127.0.0.1:9090"
  token: "secret"
`
		if _, err := Parse([]byte("traffic_stats:\n  enabled: true\n" + probeOnly)); err == nil || !strings.Contains(err.Error(), "traffic_stats.database must be set") {
			t.Fatalf("expected error without data/database, got %v", err)
		}
		cfg, err := Parse([]byte("traffic_stats:\n  enabled: true\n  database: /tmp/ps-traffic.db\n" + probeOnly))
		if err != nil {
			t.Fatal(err)
		}
		if !cfg.TrafficStats.Enabled || cfg.TrafficStats.Database != "/tmp/ps-traffic.db" {
			t.Fatalf("TrafficStats = %+v", cfg.TrafficStats)
		}
	})

	t.Run("rejects invalid traffic_stats settings", func(t *testing.T) {
		for _, tc := range []struct {
			snippet string
			want    string
		}{
			{"traffic_stats: true\n", "traffic_stats must be a mapping"},
			{"traffic_stats: [/tmp/a.db]\n", "traffic_stats must be a mapping"},
			{"traffic_stats:\n  enabled: true\n  retention_days: -1\n", "retention_days must be non-negative"},
			{"traffic_stats:\n  enabled: false\n  retention_days: -1\n", "retention_days must be non-negative"},
			{"traffic_stats:\n  enabled: true\n  flush_interval: 0s\n", "flush_interval must be positive"},
			{"traffic_stats:\n  enabled: true\n  flush_interval: -2s\n", "flush_interval must be positive"},
			{"traffic_stats:\n  enabled: true\n  unknown_field: 1\n", "field unknown_field"},
		} {
			if _, err := Parse([]byte(tc.snippet + base)); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("snippet %q: error = %v, want %q", tc.snippet, err, tc.want)
			}
		}
	})
}
