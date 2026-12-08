package outbound

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"time"

	"proxy-selector/internal/subscription"
)

type Networks uint8

const (
	NetworkTCP Networks = 1 << iota
	NetworkUDP
)

// DetourNetworks describes the transports a prefix must supply to this node.
func (n Node) DetourNetworks(networks Networks) Networks {
	if networks&NetworkUDP == 0 {
		return networks
	}
	switch n.Config.Type {
	case subscription.TypeVLESS, subscription.TypeVMess:
		return NetworkTCP
	case subscription.TypeSOCKS5:
		return networks | NetworkTCP
	default:
		return networks
	}
}

type Detour struct {
	Key   string
	Paths func(ctx context.Context, node Node, networks Networks, probe bool) iter.Seq[Path]
}

type Path struct {
	Dialer    Dialer
	Nodes     []string
	OnSuccess func()
	OnFailure func()
}

// PathTrace reports the concrete hop chain and attempt count produced by TryPathsTrace.
type PathTrace struct {
	Nodes    []string
	Attempts int
}

// TryPaths shares the caller's deadline across all paths. The operation owns
// unsuccessful connections and decides when a path has succeeded.
func TryPaths[T any](ctx context.Context, node Node, networks Networks, probe bool,
	open func(context.Context, Dialer) (T, error),
) (T, error) {
	result, _, err := TryPathsTrace(ctx, node, networks, probe, open, nil)
	return result, err
}

// TryPathsTrace behaves like TryPaths while recording attempted paths and notifying
// onAttemptFail for each non-canceled path dial error.
func TryPathsTrace[T any](ctx context.Context, node Node, networks Networks, probe bool,
	open func(context.Context, Dialer) (T, error),
	onAttemptFail func(nodes []string, duration time.Duration, err error),
) (T, PathTrace, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, PathTrace{}, err
	}
	if node.Detour == nil {
		nodes := singleNodeChain(node)
		start := time.Now()
		result, err := open(ctx, node.Dialer)
		trace := PathTrace{Nodes: nodes, Attempts: 1}
		if err != nil {
			if onAttemptFail != nil && !errors.Is(ctx.Err(), context.Canceled) {
				onAttemptFail(nodes, time.Since(start), err)
			}
			return zero, trace, err
		}
		return result, trace, nil
	}
	var lastErr error
	attempts := 0
	for path := range node.Detour.Paths(ctx, node, networks, probe) {
		if ctx.Err() != nil {
			break
		}
		nodes := path.Nodes
		if len(nodes) == 0 {
			nodes = fallbackDetourChain(node)
		}
		attempts++
		start := time.Now()
		result, err := open(ctx, path.Dialer)
		if err != nil {
			if !probe && path.OnFailure != nil && !errors.Is(ctx.Err(), context.Canceled) {
				path.OnFailure()
			}
			if onAttemptFail != nil && !errors.Is(ctx.Err(), context.Canceled) {
				onAttemptFail(nodes, time.Since(start), err)
			}
			lastErr = err
			continue
		}
		if !probe && path.OnSuccess != nil {
			path.OnSuccess()
		}
		return result, PathTrace{Nodes: nodes, Attempts: attempts}, nil
	}
	if err := ctx.Err(); err != nil {
		return zero, PathTrace{Attempts: attempts}, fmt.Errorf("detour %q: %w", node.Detour.Key, err)
	}
	if lastErr == nil {
		lastErr = errors.New("no usable path")
	}
	return zero, PathTrace{Attempts: attempts}, fmt.Errorf("detour %q: %w", node.Detour.Key, lastErr)
}

func nodeLabel(node Node) string {
	if node.Config.Name != "" {
		return node.Config.Name
	}
	if node.Config.Host == "" && node.Config.Port == 0 {
		return ""
	}
	return node.Config.Label()
}

func singleNodeChain(node Node) []string {
	if label := nodeLabel(node); label != "" {
		return []string{label}
	}
	return nil
}

func fallbackDetourChain(node Node) []string {
	var nodes []string
	if node.Detour != nil && node.Detour.Key != "" {
		nodes = append(nodes, node.Detour.Key)
	}
	if label := nodeLabel(node); label != "" {
		nodes = append(nodes, label)
	}
	return nodes
}
