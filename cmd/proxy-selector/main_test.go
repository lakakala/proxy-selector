package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"

	"proxy-selector/internal/config"
)

func TestRunCLIVersion(t *testing.T) {
	orig := version
	version = "1.2.3"
	t.Cleanup(func() { version = orig })

	var stdout, stderr bytes.Buffer
	called := false
	err := runCLI(context.Background(), []string{"-version"}, &stdout, &stderr, func(context.Context, string, bool, io.Writer) error {
		called = true
		return nil
	})
	if err != nil {
		t.Fatalf("runCLI(-version) error = %v", err)
	}
	if called {
		t.Fatal("runner should not be invoked when -version is passed")
	}
	if got := stdout.String(); got != "1.2.3\n" {
		t.Fatalf("stdout = %q, want %q", got, "1.2.3\n")
	}
	if stderr.Len() != 0 {
		t.Fatalf("unexpected stderr: %q", stderr.String())
	}
}

func TestRunCLIConfigFlag(t *testing.T) {
	origLogger := slog.Default()
	t.Cleanup(func() { slog.SetDefault(origLogger) })

	var stdout, stderr bytes.Buffer
	var gotPath string
	var gotDebug bool
	err := runCLI(context.Background(), []string{"-c", "/etc/proxy-selector/config.yaml", "-debug"}, &stdout, &stderr, func(_ context.Context, path string, debug bool, _ io.Writer) error {
		gotPath = path
		gotDebug = debug
		return nil
	})
	if err != nil {
		t.Fatalf("runCLI(-c) error = %v", err)
	}
	if gotPath != "/etc/proxy-selector/config.yaml" {
		t.Fatalf("config path = %q, want %q", gotPath, "/etc/proxy-selector/config.yaml")
	}
	if !gotDebug {
		t.Fatal("debug flag was not forwarded to runner")
	}
	if !slog.Default().Enabled(context.Background(), slog.LevelDebug) {
		t.Fatal("default logger should enable DEBUG when -debug is passed")
	}
}

func TestRunCLIHelpAndInvalidFlag(t *testing.T) {
	var stdout, stderr bytes.Buffer
	called := false
	err := runCLI(context.Background(), []string{"-h"}, &stdout, &stderr, func(context.Context, string, bool, io.Writer) error {
		called = true
		return nil
	})
	if err != nil {
		t.Fatalf("runCLI(-h) error = %v", err)
	}
	if called {
		t.Fatal("runner should not be invoked on -h")
	}
	if !strings.Contains(stderr.String(), "-version") {
		t.Fatalf("usage output missing -version flag: %q", stderr.String())
	}

	stderr.Reset()
	err = runCLI(context.Background(), []string{"-unknown-flag"}, &stdout, &stderr, func(context.Context, string, bool, io.Writer) error {
		called = true
		return nil
	})
	if err == nil {
		t.Fatal("expected error for unknown flag")
	}
	if called {
		t.Fatal("runner should not be invoked on flag error")
	}
}

func TestNewLoggerFormatAndDebugOverride(t *testing.T) {
	var buf bytes.Buffer
	jsonLogger := newLogger(&buf, config.LogConfig{Level: slog.LevelError, Format: config.LogFormatJSON}, true)
	jsonLogger.Debug("probe detail", "domain", "example.com", "source_ip", "192.0.2.10")

	var record map[string]any
	if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
		t.Fatalf("expected valid JSON log line, got %q: %v", buf.String(), err)
	}
	if record["level"] != "DEBUG" || record["msg"] != "probe detail" || record["domain"] != "example.com" || record["source_ip"] != "192.0.2.10" {
		t.Fatalf("unexpected JSON record: %#v", record)
	}

	buf.Reset()
	warnLogger := newLogger(&buf, config.LogConfig{Level: slog.LevelWarn, Format: config.LogFormatText}, false)
	warnLogger.Info("suppressed")
	warnLogger.Warn("visible", "source_ip", "192.0.2.11")
	out := buf.String()
	if strings.Contains(out, "suppressed") || !strings.Contains(out, "level=WARN") || !strings.Contains(out, "source_ip=192.0.2.11") {
		t.Fatalf("unexpected text log output: %q", out)
	}
}
