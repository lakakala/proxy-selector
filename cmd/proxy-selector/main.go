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

func runCLI(ctx context.Context, args []string, stdout, stderr io.Writer, runner func(context.Context, string) error) error {
	fs := flag.NewFlagSet("proxy-selector", flag.ContinueOnError)
	fs.SetOutput(stderr)
	path := fs.String("c", "config.yaml", "YAML configuration file")
	debug := fs.Bool("debug", false, "log individual probe results")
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
	if *debug {
		slog.SetLogLoggerLevel(slog.LevelDebug)
	}
	return runner(ctx, *path)
}

func run(ctx context.Context, path string) error {
	cfg, err := config.Load(path)
	if err != nil {
		return err
	}
	running, err := service.Listen(ctx, cfg)
	if err != nil {
		return err
	}
	return running.Serve(ctx)
}
