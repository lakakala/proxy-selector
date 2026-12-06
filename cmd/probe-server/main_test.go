package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"proxy-selector/internal/speedtest"
)

func TestRunCLIVersionAndFlags(t *testing.T) {
	prev := version
	version = "1.2.3-test"
	t.Cleanup(func() { version = prev })

	var stdout, stderr bytes.Buffer
	called := false
	err := runCLI(t.Context(), []string{"-version"}, nil, &stdout, &stderr, func(context.Context, speedtest.ServerConfig) error {
		called = true
		return nil
	})
	if err != nil {
		t.Fatalf("runCLI(-version) error = %v", err)
	}
	if called {
		t.Fatal("runner was called for -version")
	}
	if strings.TrimSpace(stdout.String()) != "1.2.3-test" {
		t.Fatalf("stdout = %q, want 1.2.3-test", stdout.String())
	}
}

func TestRunCLITokenRequiredAndEnvFallback(t *testing.T) {
	var stdout, stderr bytes.Buffer
	// Missing token in flags, config, and env must fail.
	err := runCLI(t.Context(), []string{"-listen", "127.0.0.1:0"}, func(string) string { return "" }, &stdout, &stderr, func(context.Context, speedtest.ServerConfig) error {
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "token") {
		t.Fatalf("expected token error, got %v", err)
	}

	// PROBE_SERVER_TOKEN env fallback succeeds.
	var got speedtest.ServerConfig
	err = runCLI(t.Context(), []string{"-listen", "127.0.0.1:0"}, func(k string) string {
		if k == "PROBE_SERVER_TOKEN" {
			return "env-secret"
		}
		return ""
	}, &stdout, &stderr, func(_ context.Context, cfg speedtest.ServerConfig) error {
		got = cfg
		return nil
	})
	if err != nil {
		t.Fatalf("env fallback error = %v", err)
	}
	if got.Token != "env-secret" || got.Listen != "127.0.0.1:0" {
		t.Fatalf("unexpected config: %+v", got)
	}
}

func TestRunCLIConfigFileAndFlagOverrides(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "probe-server.yaml")
	raw := `
listen: "127.0.0.1:19090"
token: "yaml-secret"
max_conns: 64
max_download_bytes: "32MiB"
max_download_duration: 10s
max_upload_bytes: "16MiB"
max_upload_duration: 8s
max_ping_count: 50
idle_timeout: 20s
`
	if err := os.WriteFile(cfgPath, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}

	var got speedtest.ServerConfig
	var stdout, stderr bytes.Buffer
	err := runCLI(t.Context(), []string{
		"-c", cfgPath,
		"-listen", "127.0.0.1:29090",
		"-max-download-bytes", "12MiB",
	}, nil, &stdout, &stderr, func(_ context.Context, cfg speedtest.ServerConfig) error {
		got = cfg
		return nil
	})
	if err != nil {
		t.Fatalf("runCLI with config error = %v", err)
	}
	if got.Listen != "127.0.0.1:29090" {
		t.Fatalf("Listen = %q, want override 127.0.0.1:29090", got.Listen)
	}
	if got.Token != "yaml-secret" {
		t.Fatalf("Token = %q, want yaml-secret", got.Token)
	}
	if got.MaxConns != 64 || got.MaxDownloadBytes != speedtest.ByteSize(12<<20) || got.MaxDownloadDuration != 10*time.Second {
		t.Fatalf("unexpected config: %+v", got)
	}
	if got.MaxUploadBytes != speedtest.ByteSize(16<<20) || got.MaxUploadDuration != 8*time.Second || got.MaxPingCount != 50 || got.IdleTimeout != 20*time.Second {
		t.Fatalf("unexpected config: %+v", got)
	}

	// Reject unknown YAML fields.
	badPath := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(badPath, []byte("token: ok\nunknown_field: 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := runCLI(t.Context(), []string{"-c", badPath}, nil, &stdout, &stderr, func(context.Context, speedtest.ServerConfig) error { return nil }); err == nil {
		t.Fatal("expected unknown YAML field to fail")
	}
}

func TestExampleProbeServerConfig(t *testing.T) {
	cfg, err := loadConfig(filepath.Join("..", "..", "examples", "probe-server.yaml"))
	if err != nil {
		t.Fatalf("loadConfig(examples/probe-server.yaml) error = %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("examples/probe-server.yaml Validate() error = %v", err)
	}
}

func TestServeStartAndGracefulShutdown(t *testing.T) {
	cfg := speedtest.DefaultServerConfig()
	cfg.Listen = "127.0.0.1:0"
	cfg.Token = "serve-secret"

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, cfg)
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve returned error on shutdown: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve did not exit after cancel")
	}
}
