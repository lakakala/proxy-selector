package config

import (
	"log/slog"
	"strings"
	"testing"
)

func TestParseLogConfig(t *testing.T) {
	const base = `
data: ./data
outputs:
  - key: direct
    type: direct
input_groups:
  - inputs: [{type: socks5}]
    routers: [{type: all, output_key: direct}]
`
	t.Run("defaults when omitted", func(t *testing.T) {
		cfg, err := Parse([]byte(base))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Log.Level != slog.LevelInfo || cfg.Log.Format != LogFormatText {
			t.Fatalf("Log = %+v, want default info/text", cfg.Log)
		}
	})

	t.Run("defaults when null or empty", func(t *testing.T) {
		for _, snippet := range []string{"log: null\n", "log: {}\n"} {
			cfg, err := Parse([]byte(snippet + base))
			if err != nil {
				t.Fatalf("snippet %q: %v", snippet, err)
			}
			if cfg.Log.Level != slog.LevelInfo || cfg.Log.Format != LogFormatText {
				t.Fatalf("snippet %q: Log = %+v, want default info/text", snippet, cfg.Log)
			}
		}
	})

	t.Run("valid levels and formats", func(t *testing.T) {
		for _, tc := range []struct {
			levelText  string
			formatText string
			wantLevel  slog.Level
			wantFormat string
		}{
			{"debug", "text", slog.LevelDebug, LogFormatText},
			{"INFO", "JSON", slog.LevelInfo, LogFormatJSON},
			{"warn", "json", slog.LevelWarn, LogFormatJSON},
			{"error", "text", slog.LevelError, LogFormatText},
		} {
			body := "log:\n  level: " + tc.levelText + "\n  format: " + tc.formatText + "\n" + base
			cfg, err := Parse([]byte(body))
			if err != nil {
				t.Fatalf("%s/%s: %v", tc.levelText, tc.formatText, err)
			}
			if cfg.Log.Level != tc.wantLevel || cfg.Log.Format != tc.wantFormat {
				t.Fatalf("%s/%s: Log = %+v, want %v/%s", tc.levelText, tc.formatText, cfg.Log, tc.wantLevel, tc.wantFormat)
			}
		}
	})

	t.Run("probe_server only mode preserves log config", func(t *testing.T) {
		const body = `
log:
  level: debug
  format: json
probe_server:
  listen: "127.0.0.1:9090"
  token: "secret"
`
		cfg, err := Parse([]byte(body))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Log.Level != slog.LevelDebug || cfg.Log.Format != LogFormatJSON {
			t.Fatalf("Log = %+v, want debug/json", cfg.Log)
		}
	})

	t.Run("rejects invalid log settings", func(t *testing.T) {
		for _, tc := range []struct {
			snippet string
			want    string
		}{
			{"log: verbose\n", "log must be a mapping"},
			{"log: [debug]\n", "log must be a mapping"},
			{"log:\n  level: trace\n", "log.level must be debug, info, warn, or error"},
			{"log:\n  format: yaml\n", "log.format must be text or json"},
			{"log:\n  unknown: true\n", "field unknown"},
		} {
			if _, err := Parse([]byte(tc.snippet + base)); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("snippet %q: error = %v, want substring %q", tc.snippet, err, tc.want)
			}
		}
	})
}
