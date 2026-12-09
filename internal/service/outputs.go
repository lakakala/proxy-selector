package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"sync"
	"time"

	"proxy-selector/internal/cache"
	"proxy-selector/internal/config"
	"proxy-selector/internal/outbound"
	"proxy-selector/internal/subscription"
)

type outputPool struct {
	dataDir   string
	sources   []config.Output
	indices   []int
	snapshots [][]outbound.Node
	updatedAt []time.Time
	lastError []string
	onError   func(int, error)
}

// Static node errors are configuration errors. Subscription errors affect
// only that source, as long as a reachable output can handle requests.
func loadOutputs(ctx context.Context, dataDir string, sources []config.Output, indices []int) (*outputPool, error) {
	pool := &outputPool{
		dataDir:   dataDir,
		sources:   sources,
		indices:   indices,
		snapshots: make([][]outbound.Node, len(sources)),
		updatedAt: make([]time.Time, len(sources)),
		lastError: make([]string, len(sources)),
	}
	var hasBlackhole bool
	for _, i := range indices {
		source := sources[i]
		switch source.Type {
		case config.OutputBlackhole:
			hasBlackhole = true
			continue
		case config.OutputDirect:
			pool.snapshots[i] = []outbound.Node{outbound.NewDirect()}
			continue
		}
		if source.Subscription.URL != "" {
			continue
		}
		node, err := outbound.New(ctx, source.Node)
		if err != nil {
			return nil, fmt.Errorf("outputs[%d]: %w", i, err)
		}
		pool.snapshots[i] = []outbound.Node{node}
	}

	var fetches sync.WaitGroup
	for _, i := range indices {
		source := sources[i]
		if source.Subscription.URL == "" {
			continue
		}
		fetches.Go(func() {
			nodes, _, err := pool.loadSubscription(ctx, i, true)
			if err != nil {
				if ctx.Err() == nil {
					pool.lastError[i] = err.Error()
					slog.Warn("initial subscription load failed", "output", i, "output_key", source.Key, "error", err)
				}
				return
			}
			pool.snapshots[i] = nodes
			pool.updatedAt[i] = time.Now()
		})
	}
	fetches.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if hasBlackhole {
		return pool, nil
	}
	for _, nodes := range pool.snapshots {
		if len(nodes) != 0 {
			return pool, nil
		}
	}
	return nil, errors.New("no usable nodes from any output")
}

func (pool *outputPool) merged(indices []int) []outbound.Node {
	var merged []outbound.Node
	seen := make(map[outbound.NodeKey]bool)
	for _, index := range indices {
		for _, node := range pool.snapshots[index] {
			key := node.Key()
			if seen[key] {
				continue
			}
			seen[key] = true
			merged = append(merged, node)
		}
	}
	return merged
}

type outputUpdate struct {
	index     int
	nodes     []outbound.Node
	updatedAt time.Time
	err       error
}

func (pool *outputPool) refresh(ctx context.Context, publish func(outputUpdate)) {
	updates := make(chan outputUpdate)
	var fetches sync.WaitGroup
	hasSubscription := false
	for _, i := range pool.indices {
		source := pool.sources[i]
		if source.Subscription.URL == "" {
			continue
		}
		hasSubscription = true
		fetches.Go(func() { pool.refreshSubscription(ctx, i, updates) })
	}
	if !hasSubscription {
		return
	}
	defer fetches.Wait()
	for {
		select {
		case <-ctx.Done():
			return
		case update := <-updates:
			publish(update)
		}
	}
}

func (pool *outputPool) refreshSubscription(ctx context.Context, index int, updates chan<- outputUpdate) {
	source := pool.sources[index]
	ticker := time.NewTicker(source.Subscription.Refresh)
	defer ticker.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		nodes, _, err := pool.loadSubscription(ctx, index, false)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			slog.Warn("subscription refresh failed, retaining this output's previous nodes", "output", index, "output_key", source.Key, "error", err)
			if pool.onError != nil {
				pool.onError(index, err)
			}
			continue
		}
		select {
		case <-ctx.Done():
			return
		case updates <- outputUpdate{index: index, nodes: nodes, updatedAt: time.Now()}:
		}
	}
}

func (pool *outputPool) loadSubscription(ctx context.Context, index int, allowCache bool) ([]outbound.Node, int, error) {
	source := pool.sources[index]
	link := source.Subscription.URL
	path := filepath.Join(pool.dataDir, "subscriptions", cache.Key(link)+".txt")
	nodes, skipped, err := updateSubscription(ctx, link, path)
	if err != nil {
		if !allowCache || ctx.Err() != nil {
			return nil, skipped, err
		}
		body, _, cacheErr := cache.Read(path, subscription.MaxBodySize)
		if cacheErr == nil {
			nodes, skipped, cacheErr = subscriptionNodes(ctx, body)
		}
		if cacheErr != nil {
			return nil, skipped, errors.Join(err, fmt.Errorf("load cached subscription: %w", cacheErr))
		}
		slog.Warn("using cached subscription", "output", index, "output_key", source.Key, "error", err)
	}
	slog.Info("subscription loaded", "output", index, "output_key", source.Key, "nodes", len(nodes), "skipped", skipped)
	return nodes, skipped, nil
}

func updateSubscription(ctx context.Context, link, path string) ([]outbound.Node, int, error) {
	body, err := subscription.Fetch(ctx, link)
	if err != nil {
		return nil, 0, err
	}
	nodes, skipped, err := subscriptionNodes(ctx, body)
	if err != nil {
		return nil, skipped, err
	}
	if err := cache.Replace(ctx, path, body); err != nil {
		return nil, skipped, fmt.Errorf("save subscription cache: %w", err)
	}
	return nodes, skipped, nil
}

func subscriptionNodes(ctx context.Context, body []byte) ([]outbound.Node, int, error) {
	entries, parseErrors := subscription.Parse(subscription.Decode(body))
	skipped := len(parseErrors)
	nodes := make([]outbound.Node, 0, len(entries))
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, skipped, err
		}
		node, err := outbound.New(ctx, entry)
		if err != nil {
			skipped++
			continue
		}
		nodes = append(nodes, node)
	}
	if len(nodes) == 0 {
		return nil, skipped, errors.New("subscription contains no usable outbound configurations")
	}
	return nodes, skipped, nil
}
