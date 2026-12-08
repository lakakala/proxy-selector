package service

import (
	"context"
	"iter"
	"slices"

	"proxy-selector/internal/outbound"
	"proxy-selector/internal/strategy"
)

func (g *outputGraph) newDetour(index int) *outbound.Detour {
	return &outbound.Detour{
		Key: g.outputs[index].Key,
		Paths: func(ctx context.Context, node outbound.Node, networks outbound.Networks, probe bool) iter.Seq[outbound.Path] {
			return g.detourPaths(ctx, index, node, networks, probe)
		},
	}
}

func (g *outputGraph) detourPaths(ctx context.Context, index int, node outbound.Node, networks outbound.Networks, probe bool) iter.Seq[outbound.Path] {
	return func(yield func(outbound.Path) bool) {
		planner := pathPlanner{
			graph:      g,
			probe:      probe,
			selections: make(map[outputRequest]strategy.Selection),
		}
		for path := range planner.paths(ctx, index, node.Config.Host, node.DetourNetworks(networks)) {
			onSuccess := g.wrapCallback(path.OnSuccess)
			onFailure := g.wrapCallback(path.OnFailure)
			nodes := append(slices.Clone(path.Nodes), node.Config.Label())
			if !yield(outbound.Path{Dialer: node.Via(path.Dialer), Nodes: nodes, OnSuccess: onSuccess, OnFailure: onFailure}) {
				return
			}
		}
	}
}

func (g *outputGraph) wrapCallback(fn func()) func() {
	if fn == nil {
		return nil
	}
	return func() {
		g.mu.RLock()
		defer g.mu.RUnlock()
		fn()
	}
}

func combinePathCallbacks(first, second func()) func() {
	if first == nil {
		return second
	}
	if second == nil {
		return first
	}
	return func() {
		first()
		second()
	}
}

type pathPlanner struct {
	graph      *outputGraph
	probe      bool
	selections map[outputRequest]strategy.Selection
}

func (p *pathPlanner) selectCandidates(index int, host string, networks outbound.Networks) strategy.Selection {
	request := strategy.Request{Protocol: strategy.TCP, Host: host, ReadOnly: p.probe}
	if networks&outbound.NetworkUDP != 0 {
		request.Protocol = strategy.UDP
		request.RequireTCP = networks&outbound.NetworkTCP != 0
	}
	key := outputRequest{index: index, Request: request}
	if selected, ok := p.selections[key]; ok {
		return selected
	}
	// Hold the graph lock only while snapshotting this hop's candidates so
	// dialing a prefix cannot delay refreshes and unused backup candidates do
	// not advance upstream round-robin state.
	p.graph.mu.RLock()
	selected := p.graph.evaluate(index, request, p.selections)
	p.graph.mu.RUnlock()
	return selected
}

func (p *pathPlanner) paths(ctx context.Context, index int, host string, networks outbound.Networks) iter.Seq[outbound.Path] {
	return func(yield func(outbound.Path) bool) {
		if ctx.Err() != nil {
			return
		}
		selected := p.selectCandidates(index, host, networks)
		for _, candidate := range selected.Candidates {
			if ctx.Err() != nil {
				return
			}
			node := candidate.Node
			var selfSuccess, selfFailure func()
			if !p.probe {
				if selected.OnSuccess != nil {
					onSuccess := selected.OnSuccess
					current := candidate
					selfSuccess = func() { onSuccess(current) }
				}
				if selected.OnFailure != nil {
					onFailure := selected.OnFailure
					current := candidate
					selfFailure = func() { onFailure(current) }
				}
			}
			if node.Detour == nil {
				if !yield(outbound.Path{Dialer: node.Dialer, Nodes: []string{node.Config.Label()}, OnSuccess: selfSuccess, OnFailure: selfFailure}) {
					return
				}
				continue
			}
			previous := p.graph.indices[node.Detour.Key]
			for prefix := range p.paths(ctx, previous, node.Config.Host, node.DetourNetworks(networks)) {
				onSuccess := combinePathCallbacks(prefix.OnSuccess, selfSuccess)
				onFailure := combinePathCallbacks(prefix.OnFailure, selfFailure)
				nodes := append(slices.Clone(prefix.Nodes), node.Config.Label())
				if !yield(outbound.Path{Dialer: node.Via(prefix.Dialer), Nodes: nodes, OnSuccess: onSuccess, OnFailure: onFailure}) {
					return
				}
			}
		}
	}
}
