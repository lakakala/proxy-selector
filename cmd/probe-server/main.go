package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"gopkg.in/yaml.v3"

	"proxy-selector/internal/speedtest"
)

var version = "dev"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := runCLI(ctx, os.Args[1:], os.Getenv, os.Stdout, os.Stderr, serve); err != nil {
		slog.Error("probe-server stopped", "error", err)
		os.Exit(1)
	}
}

func runCLI(
	ctx context.Context,
	args []string,
	getenv func(string) string,
	stdout, stderr io.Writer,
	runner func(context.Context, speedtest.ServerConfig) error,
) error {
	defaults := speedtest.DefaultServerConfig()
	fs := flag.NewFlagSet("probe-server", flag.ContinueOnError)
	fs.SetOutput(stderr)

	configPath := fs.String("c", "", "optional YAML configuration file")
	listen := fs.String("listen", defaults.Listen, "TCP listen address (host:port)")
	token := fs.String("token", "", "required HMAC authentication token (falls back to PROBE_SERVER_TOKEN)")
	maxConns := fs.Int("max-conns", defaults.MaxConns, "maximum concurrent client connections")
	maxDownloadBytes := defaults.MaxDownloadBytes
	fs.Var(&maxDownloadBytes, "max-download-bytes", "maximum download bytes per request (e.g. 64MiB)")
	maxDownloadDuration := fs.Duration("max-download-duration", defaults.MaxDownloadDuration, "maximum download duration per request")
	maxUploadBytes := defaults.MaxUploadBytes
	fs.Var(&maxUploadBytes, "max-upload-bytes", "maximum upload bytes per request (e.g. 64MiB)")
	maxUploadDuration := fs.Duration("max-upload-duration", defaults.MaxUploadDuration, "maximum upload duration per request")
	maxPingCount := fs.Int("max-ping-count", defaults.MaxPingCount, "maximum RTT pings per session")
	idleTimeout := fs.Duration("idle-timeout", defaults.IdleTimeout, "per-frame idle timeout")
	debug := fs.Bool("debug", false, "enable debug logging")
	showVersion := fs.Bool("version", false, "print version and exit")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %s", strings.Join(fs.Args(), " "))
	}
	if *showVersion {
		_, err := fmt.Fprintln(stdout, version)
		return err
	}
	if *debug {
		slog.SetLogLoggerLevel(slog.LevelDebug)
	}

	cfg := defaults
	if *configPath != "" {
		loaded, err := loadConfig(*configPath)
		if err != nil {
			return err
		}
		cfg = loaded
	}

	explicit := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		explicit[f.Name] = true
	})
	if explicit["listen"] {
		cfg.Listen = *listen
	}
	if explicit["token"] {
		cfg.Token = *token
	}
	if explicit["max-conns"] {
		cfg.MaxConns = *maxConns
	}
	if explicit["max-download-bytes"] {
		cfg.MaxDownloadBytes = maxDownloadBytes
	}
	if explicit["max-download-duration"] {
		cfg.MaxDownloadDuration = *maxDownloadDuration
	}
	if explicit["max-upload-bytes"] {
		cfg.MaxUploadBytes = maxUploadBytes
	}
	if explicit["max-upload-duration"] {
		cfg.MaxUploadDuration = *maxUploadDuration
	}
	if explicit["max-ping-count"] {
		cfg.MaxPingCount = *maxPingCount
	}
	if explicit["idle-timeout"] {
		cfg.IdleTimeout = *idleTimeout
	}
	if strings.TrimSpace(cfg.Token) == "" && getenv != nil {
		cfg.Token = getenv("PROBE_SERVER_TOKEN")
	}
	if err := cfg.Validate(); err != nil {
		return err
	}
	return runner(ctx, cfg)
}

func loadConfig(path string) (speedtest.ServerConfig, error) {
	body, err := os.ReadFile(path)
	if err != nil {
		return speedtest.ServerConfig{}, err
	}
	cfg, err := parseConfig(body)
	if err != nil {
		return speedtest.ServerConfig{}, fmt.Errorf("config %s: %w", path, err)
	}
	return cfg, nil
}

func parseConfig(body []byte) (speedtest.ServerConfig, error) {
	cfg := speedtest.DefaultServerConfig()
	if len(bytes.TrimSpace(body)) == 0 {
		return cfg, nil
	}
	decoder := yaml.NewDecoder(bytes.NewReader(body))
	decoder.KnownFields(true)
	if err := decoder.Decode(&cfg); err != nil {
		return speedtest.ServerConfig{}, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return speedtest.ServerConfig{}, errors.New("configuration must contain a single YAML document")
	}
	return cfg, nil
}

func serve(ctx context.Context, cfg speedtest.ServerConfig) error {
	srv, err := speedtest.Listen(ctx, cfg)
	if err != nil {
		return err
	}
	slog.Info("probe-server listening",
		"address", srv.Addr(),
		"max_conns", cfg.MaxConns,
		"max_download_bytes", cfg.MaxDownloadBytes.String(),
		"max_download_duration", cfg.MaxDownloadDuration,
		"max_upload_bytes", cfg.MaxUploadBytes.String(),
		"max_upload_duration", cfg.MaxUploadDuration,
		"max_ping_count", cfg.MaxPingCount,
		"idle_timeout", cfg.IdleTimeout,
	)
	return srv.Serve(ctx)
}

// Keep time imported explicitly for flag.Duration readability if refactored.
var _ = time.Second
