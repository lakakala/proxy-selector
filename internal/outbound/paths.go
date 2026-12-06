package outbound

import (
	"context"
	"errors"
	"fmt"
	"iter"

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
	OnSuccess func()
	OnFailure func()
}

// TryPaths shares the caller's deadline across all paths. The operation owns
// unsuccessful connections and decides when a path has succeeded.
func TryPaths[T any](ctx context.Context, node Node, networks Networks, probe bool,
	open func(context.Context, Dialer) (T, error),
) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if node.Detour == nil {
		return open(ctx, node.Dialer)
	}
	var lastErr error
	for path := range node.Detour.Paths(ctx, node, networks, probe) {
		if ctx.Err() != nil {
			break
		}
		result, err := open(ctx, path.Dialer)
		if err != nil {
			if !probe && path.OnFailure != nil && !errors.Is(ctx.Err(), context.Canceled) {
				path.OnFailure()
			}
			lastErr = err
			continue
		}
		if !probe && path.OnSuccess != nil {
			path.OnSuccess()
		}
		return result, nil
	}
	if err := ctx.Err(); err != nil {
		return zero, fmt.Errorf("detour %q: %w", node.Detour.Key, err)
	}
	if lastErr == nil {
		lastErr = errors.New("no usable path")
	}
	return zero, fmt.Errorf("detour %q: %w", node.Detour.Key, lastErr)
}
