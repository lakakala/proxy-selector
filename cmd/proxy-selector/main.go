package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"proxy-selector/internal/config"
	"proxy-selector/internal/service"
)

func main() {
	path := flag.String("c", "config.yaml", "YAML configuration file")
	debug := flag.Bool("debug", false, "log individual probe results")
	flag.Parse()
	if *debug {
		slog.SetLogLoggerLevel(slog.LevelDebug)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *path); err != nil {
		slog.Error("proxy-selector stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, path string) error {
	cfg, err := config.Load(path)
	if err != nil {
		return err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.SOCKS5.Listen)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.SOCKS5.Listen, err)
	}
	return service.Serve(ctx, listener, cfg)
}
