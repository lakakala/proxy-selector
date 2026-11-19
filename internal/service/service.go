package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"proxy-selector/internal/config"
	"proxy-selector/internal/outbound"
	"proxy-selector/internal/socks5"
	"proxy-selector/internal/subscription"
)

func Serve(ctx context.Context, listener net.Listener, cfg config.Config) error {
	defer listener.Close()
	nodes, err := loadNodes(ctx, cfg.Subscription.URL)
	if ctx.Err() != nil {
		return nil
	}
	if err != nil {
		return fmt.Errorf("load initial subscription: %w", err)
	}
	cfg.Strategy.UpdateNodes(nodes)

	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	workers.Go(func() { cfg.Strategy.Run(ctx) })
	workers.Go(func() { refresh(ctx, cfg) })
	defer func() {
		cancel()
		workers.Wait()
	}()

	slog.Info("SOCKS5 listening", "address", listener.Addr(), "strategy", cfg.StrategyName)
	server := socks5.Server{Config: cfg.SOCKS5, Strategy: cfg.Strategy}
	return server.Serve(ctx, listener)
}

func refresh(ctx context.Context, cfg config.Config) {
	ticker := time.NewTicker(cfg.Subscription.Refresh)
	defer ticker.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		nodes, err := loadNodes(ctx, cfg.Subscription.URL)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			slog.Warn("subscription refresh failed, retaining previous nodes", "error", err)
			continue
		}
		cfg.Strategy.UpdateNodes(nodes)
	}
}

func loadNodes(ctx context.Context, source string) ([]outbound.Node, error) {
	entries, skipped, err := subscription.Load(ctx, source)
	if err != nil {
		return nil, err
	}
	nodes := make([]outbound.Node, 0, len(entries))
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		node, err := outbound.New(ctx, entry)
		if err != nil {
			skipped++
			continue
		}
		nodes = append(nodes, node)
	}
	if len(nodes) == 0 {
		return nil, errors.New("subscription contains no usable outbound configurations")
	}
	slog.Info("subscription loaded", "nodes", len(nodes), "skipped", skipped)
	return nodes, nil
}
