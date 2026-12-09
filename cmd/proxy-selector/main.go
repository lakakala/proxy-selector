package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"proxy-selector/internal/config"
	"proxy-selector/internal/service"
)

var version = "dev"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := runCLI(ctx, os.Args[1:], os.Stdout, os.Stderr, run); err != nil {
		slog.Error("proxy-selector stopped", "error", err)
		os.Exit(1)
	}
}

func runCLI(ctx context.Context, args []string, stdout, stderr io.Writer, runner func(context.Context, string, bool, io.Writer) error) error {
	fs := flag.NewFlagSet("proxy-selector", flag.ContinueOnError)
	fs.SetOutput(stderr)
	path := fs.String("c", "config.yaml", "YAML configuration file")
	debug := fs.Bool("debug", false, "enable debug logging (overrides log.level)")
	showVersion := fs.Bool("version", false, "print version and exit")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *showVersion {
		_, err := fmt.Fprintln(stdout, version)
		return err
	}
	slog.SetDefault(newLogger(stderr, config.DefaultLogConfig(), *debug))
	return runner(ctx, *path, *debug, stderr)
}

func newLogger(w io.Writer, cfg config.LogConfig, forceDebug bool) *slog.Logger {
	level := cfg.Level
	if forceDebug {
		level = slog.LevelDebug
	}
	opts := &slog.HandlerOptions{Level: level}
	var handler slog.Handler
	if cfg.Format == config.LogFormatJSON {
		handler = slog.NewJSONHandler(w, opts)
	} else {
		handler = slog.NewTextHandler(w, opts)
	}
	return slog.New(handler)
}

func run(ctx context.Context, path string, debug bool, stderr io.Writer) error {
	cfg, err := config.Load(path)
	if err != nil {
		return err
	}
	slog.SetDefault(newLogger(stderr, cfg.Log, debug))
	effectiveLevel := cfg.Log.Level
	if debug {
		effectiveLevel = slog.LevelDebug
	}
	configPath := path
	if abs, err := filepath.Abs(path); err == nil {
		configPath = abs
	}
	running, err := service.ListenWithOptions(ctx, cfg, service.Options{
		Version:           version,
		ConfigPath:        configPath,
		EffectiveLogLevel: &effectiveLevel,
	})
	if err != nil {
		return err
	}
	return running.Serve(ctx)
}
