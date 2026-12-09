package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseControlConfig(t *testing.T) {
	const base = `
data: ./data
outputs:
  - key: direct
    type: direct
input_groups:
  - inputs: [{type: socks5}]
    routers: [{type: all, output_key: direct}]
`
	t.Run("default enabled under data dir", func(t *testing.T) {
		cfg, err := Parse([]byte(base))
		if err != nil {
			t.Fatal(err)
		}
		if !cfg.Control.Enabled || cfg.Control.Socket != filepath.Join("data", "control.sock") {
			t.Fatalf("Control = %+v, want enabled data/control.sock", cfg.Control)
		}
	})

	t.Run("explicitly disabled", func(t *testing.T) {
		cfg, err := Parse([]byte("control:\n  enabled: false\n" + base))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Control.Enabled || cfg.Control.Socket != "" {
			t.Fatalf("Control = %+v, want disabled", cfg.Control)
		}
	})

	t.Run("custom socket resolved relative to config file", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "config.yaml")
		if err := os.WriteFile(path, []byte("control:\n  socket: ./run/custom.sock\n"+base), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := Load(path)
		if err != nil {
			t.Fatal(err)
		}
		want := filepath.Join(dir, "run", "custom.sock")
		if !cfg.Control.Enabled || cfg.Control.Socket != want {
			t.Fatalf("Control = %+v, want enabled %q", cfg.Control, want)
		}
	})

	t.Run("probe_server only mode", func(t *testing.T) {
		const probeOnly = `
probe_server:
  listen: "127.0.0.1:9090"
  token: "secret"
`
		cfg, err := Parse([]byte(probeOnly))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Control.Enabled {
			t.Fatalf("expected control disabled without data dir, got %+v", cfg.Control)
		}

		cfgWithSock, err := Parse([]byte("control:\n  socket: /tmp/ps-probe.sock\n" + probeOnly))
		if err != nil {
			t.Fatal(err)
		}
		if !cfgWithSock.Control.Enabled || cfgWithSock.Control.Socket != "/tmp/ps-probe.sock" {
			t.Fatalf("Control = %+v, want enabled /tmp/ps-probe.sock", cfgWithSock.Control)
		}

		if _, err := Parse([]byte("control:\n  enabled: true\n" + probeOnly)); err == nil || !strings.Contains(err.Error(), "control.socket must be set") {
			t.Fatalf("expected error for enabled without socket/data, got %v", err)
		}
	})

	t.Run("rejects invalid control settings", func(t *testing.T) {
		for _, tc := range []struct {
			snippet string
			want    string
		}{
			{"control: true\n", "control must be a mapping"},
			{"control: [/tmp/a.sock]\n", "control must be a mapping"},
			{"control:\n  listen: 127.0.0.1:9091\n", "field listen"},
		} {
			if _, err := Parse([]byte(tc.snippet + base)); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("snippet %q: error = %v, want %q", tc.snippet, err, tc.want)
			}
		}
	})
}
