package service

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"proxy-selector/internal/config"
	"proxy-selector/internal/outbound"
	"proxy-selector/internal/strategy"
)

type probeMonitor interface {
	ProbeSettled() bool
	SetProbeObserver(func())
	EnsureProbed()
}

type namedProbe interface {
	SetOutputKey(string)
}

type outputGraph struct {
	dataDir     string
	outputs     []config.Output
	indices     map[string]int
	physical    []int
	topological []int
	probes      []outputProbe

	probeMu     sync.Mutex
	probeSignal chan struct{}

	mu      sync.RWMutex
	pool    *outputPool
	detours map[int]*outbound.Detour // shared by nodes that use the same prefix output
}

type outputProbe struct {
	index   int
	stage   strategy.Stage
	sources []int
}

type outputRequest struct {
	index int
	strategy.Request
}

func newOutputGraph(dataDir string, outputs []config.Output, roots []int) *outputGraph {
	graph := &outputGraph{
		dataDir:     dataDir,
		outputs:     outputs,
		indices:     make(map[string]int),
		probeSignal: make(chan struct{}),
		detours:     make(map[int]*outbound.Detour),
	}
	leaves := make([][]int, len(outputs))
	var collect func(int) []int
	collect = func(index int) []int {
		if leaves[index] != nil {
			return leaves[index]
		}
		output := outputs[index]
		if detour := output.Detour; detour != nil {
			collect(*detour)
			if graph.detours[*detour] == nil {
				graph.detours[*detour] = graph.newDetour(*detour)
			}
		}
		if len(output.References) == 0 {
			graph.physical = append(graph.physical, index)
			leaves[index] = []int{index}
		} else {
			seen := make(map[int]bool)
			for _, child := range output.References {
				for _, leaf := range collect(child) {
					if !seen[leaf] {
						seen[leaf] = true
						leaves[index] = append(leaves[index], leaf)
					}
				}
			}
		}
		graph.indices[output.Key] = index
		graph.topological = append(graph.topological, index)
		if output.Selection != nil {
			if named, ok := output.Selection.Stage.(namedProbe); ok {
				key := output.Key
				if key == "" {
					key = fmt.Sprintf("outputs[%d]", index)
				}
				named.SetOutputKey(key)
			}
			if monitor, ok := output.Selection.Stage.(probeMonitor); ok {
				monitor.SetProbeObserver(graph.notifyProbe)
			}
			graph.probes = append(graph.probes, outputProbe{index: index, stage: output.Selection.Stage, sources: leaves[index]})
		}
		return leaves[index]
	}
	for _, root := range roots {
		collect(root)
	}
	return graph
}

func (g *outputGraph) load(ctx context.Context) error {
	pool, err := loadOutputs(ctx, g.dataDir, g.outputs, g.physical)
	if err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.pool = pool
	for _, index := range g.physical {
		g.attachDetour(index, pool.snapshots[index])
	}
	for _, probe := range g.probes {
		probe.stage.UpdateNodes(pool.merged(probe.sources))
	}
	return nil
}

func (g *outputGraph) run(ctx context.Context) {
	var workers sync.WaitGroup
	for _, probe := range g.probes {
		workers.Go(func() { probe.stage.Run(ctx, func() { g.healthChanged(probe.index) }) })
	}
	workers.Go(func() { g.pool.refresh(ctx, g.publish) })
	workers.Wait()
}

func (g *outputGraph) publish(update outputUpdate) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.attachDetour(update.index, update.nodes)
	previous := g.pool.snapshots[update.index]
	g.pool.snapshots[update.index] = update.nodes
	var affected []bool
	if len(g.detours) != 0 {
		affected = g.affectedOutputs(update.index)
		if !slices.EqualFunc(previous, update.nodes, func(a, b outbound.Node) bool { return a.Key() == b.Key() }) {
			g.refreshDetours(affected)
		}
	}
	for _, probe := range g.probes {
		if slices.Contains(probe.sources, update.index) || (affected != nil && affected[probe.index]) {
			probe.stage.UpdateNodes(g.pool.merged(probe.sources))
		}
	}
}

func (g *outputGraph) attachedToChangedPrefix(index int, affected []bool) bool {
	detour := g.outputs[index].Detour
	return detour != nil && affected[*detour]
}

func (g *outputGraph) attachDetour(index int, nodes []outbound.Node) {
	if detour := g.outputs[index].Detour; detour != nil {
		for i := range nodes {
			nodes[i].Detour = g.detours[*detour]
		}
	}
}

func (g *outputGraph) refreshDetours(affected []bool) {
	// A new resolver invalidates health observations made on the old prefix.
	for index := range g.detours {
		if affected[index] {
			g.detours[index] = g.newDetour(index)
		}
	}
	for _, index := range g.physical {
		if g.attachedToChangedPrefix(index, affected) {
			nodes := slices.Clone(g.pool.snapshots[index])
			g.attachDetour(index, nodes)
			g.pool.snapshots[index] = nodes
		}
	}
}

func (g *outputGraph) affectedOutputs(changed int) []bool {
	affected := make([]bool, len(g.outputs))
	affected[changed] = true
	for _, index := range g.topological {
		if g.attachedToChangedPrefix(index, affected) || slices.ContainsFunc(g.outputs[index].References, func(source int) bool { return affected[source] }) {
			affected[index] = true
		}
	}
	return affected
}

func (g *outputGraph) healthChanged(index int) {
	affected := g.affectedOutputs(index)
	for _, probe := range g.probes {
		if slices.ContainsFunc(probe.sources, func(source int) bool { return g.attachedToChangedPrefix(source, affected) }) {
			probe.stage.QueueProbe()
		}
	}
}

func (g *outputGraph) selectOutput(index int, request strategy.Request) strategy.Selection {
	g.mu.RLock()
	defer g.mu.RUnlock()
	selected := g.evaluate(index, request, make(map[outputRequest]strategy.Selection))
	if onSuccess := selected.OnSuccess; onSuccess != nil {
		selected.OnSuccess = func(candidate strategy.Candidate) {
			g.mu.RLock()
			defer g.mu.RUnlock()
			onSuccess(candidate)
		}
	}
	if onFailure := selected.OnFailure; onFailure != nil {
		selected.OnFailure = func(candidate strategy.Candidate) {
			g.mu.RLock()
			defer g.mu.RUnlock()
			onFailure(candidate)
		}
	}
	return selected
}

func (g *outputGraph) evaluate(index int, request strategy.Request, memo map[outputRequest]strategy.Selection) strategy.Selection {
	key := outputRequest{index: index, Request: request}
	if selected, ok := memo[key]; ok {
		return selected
	}
	output := g.outputs[index]
	var selected strategy.Selection
	switch {
	case len(output.References) != 0:
		selected = g.mergeSelections(output.References, request, memo)
		if output.Selection != nil {
			selected = strategy.SelectFrom(output.Selection.Stage, request, selected)
		}
	case output.Selection != nil:
		selected = output.Selection.Stage.Select(request)
	default:
		nodes := g.pool.snapshots[index]
		selected.Candidates = make([]strategy.Candidate, len(nodes))
		for i, node := range nodes {
			selected.Candidates[i].Node = node
		}
	}
	memo[key] = selected
	return selected
}

func (g *outputGraph) mergeSelections(indices []int, request strategy.Request, memo map[outputRequest]strategy.Selection) strategy.Selection {
	if len(indices) == 1 {
		return g.evaluate(indices[0], request, memo)
	}
	type candidateCallbacks struct {
		onSuccess func(strategy.Candidate)
		onFailure func(strategy.Candidate)
	}
	var merged strategy.Selection
	callbacks := make(map[outbound.NodeKey]candidateCallbacks)
	hasSuccess := false
	hasFailure := false
	for _, index := range indices {
		selected := g.evaluate(index, request, memo)
		for _, candidate := range selected.Candidates {
			key := candidate.Node.Key()
			if _, exists := callbacks[key]; exists {
				continue
			}
			callbacks[key] = candidateCallbacks{onSuccess: selected.OnSuccess, onFailure: selected.OnFailure}
			hasSuccess = hasSuccess || selected.OnSuccess != nil
			hasFailure = hasFailure || selected.OnFailure != nil
			merged.Candidates = append(merged.Candidates, candidate)
		}
	}
	if hasSuccess {
		merged.OnSuccess = func(candidate strategy.Candidate) {
			if onSuccess := callbacks[candidate.Node.Key()].onSuccess; onSuccess != nil {
				onSuccess(candidate)
			}
		}
	}
	if hasFailure {
		merged.OnFailure = func(candidate strategy.Candidate) {
			if onFailure := callbacks[candidate.Node.Key()].onFailure; onFailure != nil {
				onFailure(candidate)
			}
		}
	}
	return merged
}

func (g *outputGraph) notifyProbe() {
	g.probeMu.Lock()
	close(g.probeSignal)
	g.probeSignal = make(chan struct{})
	g.probeMu.Unlock()
}

func (g *outputGraph) probeChan() <-chan struct{} {
	g.probeMu.Lock()
	ch := g.probeSignal
	g.probeMu.Unlock()
	return ch
}

func (g *outputGraph) probesFor(index int) []outputProbe {
	reachable := make([]bool, len(g.outputs))
	var mark func(int)
	mark = func(current int) {
		if reachable[current] {
			return
		}
		reachable[current] = true
		output := g.outputs[current]
		for _, child := range output.References {
			mark(child)
		}
		if output.Detour != nil {
			mark(*output.Detour)
		}
	}
	mark(index)
	var probes []outputProbe
	for _, probe := range g.probes {
		if reachable[probe.index] {
			probes = append(probes, probe)
		}
	}
	return probes
}

func (g *outputGraph) probesSettled(probes []outputProbe) bool {
	for _, probe := range probes {
		if monitor, ok := probe.stage.(probeMonitor); ok && !monitor.ProbeSettled() {
			return false
		}
	}
	return true
}

func (g *outputGraph) hasUsableTCPPath(ctx context.Context, index int, host string) bool {
	selected := g.selectOutput(index, strategy.Request{
		Protocol: strategy.TCP,
		Host:     host,
		ReadOnly: true,
	})
	for _, candidate := range selected.Candidates {
		if candidate.Node.Detour == nil {
			return true
		}
		for range candidate.Node.Detour.Paths(ctx, candidate.Node, outbound.NetworkTCP, true) {
			return true
		}
	}
	return false
}

// waitTCPReady waits until index has at least one usable TCP path or all
// probes in its dependency subgraph have settled.
func (g *outputGraph) waitTCPReady(ctx context.Context, index int, host string) error {
	probes := g.probesFor(index)
	if len(probes) == 0 {
		return nil
	}
	for _, probe := range probes {
		if monitor, ok := probe.stage.(probeMonitor); ok {
			monitor.EnsureProbed()
		}
	}
	for {
		ch := g.probeChan()
		if g.hasUsableTCPPath(ctx, index, host) || g.probesSettled(probes) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}
