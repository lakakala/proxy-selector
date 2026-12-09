package service

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"proxy-selector/internal/config"
	"proxy-selector/internal/control"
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
	reachable   []int
	leaves      [][]int
	probes      []outputProbe

	probeMu     sync.Mutex
	probeSignal chan struct{}

	mu         sync.RWMutex
	pool       *outputPool
	subUpdated []time.Time
	subError   []string
	detours    map[int]*outbound.Detour // shared by nodes that use the same prefix output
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
		subUpdated:  make([]time.Time, len(outputs)),
		subError:    make([]string, len(outputs)),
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
		graph.indices[outputLogKey(outputs, index)] = index
		if output.Key != "" {
			graph.indices[output.Key] = index
		}
		graph.topological = append(graph.topological, index)
		if output.Selection != nil {
			if named, ok := output.Selection.Stage.(namedProbe); ok {
				named.SetOutputKey(outputLogKey(outputs, index))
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
	graph.leaves = leaves
	for i := range outputs {
		if leaves[i] != nil {
			graph.reachable = append(graph.reachable, i)
		}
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
	pool.onError = g.recordSubError
	g.pool = pool
	copy(g.subUpdated, pool.updatedAt)
	copy(g.subError, pool.lastError)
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

func (g *outputGraph) recordSubError(index int, err error) {
	if err == nil {
		return
	}
	g.mu.Lock()
	g.subError[index] = err.Error()
	g.mu.Unlock()
}

func (g *outputGraph) publish(update outputUpdate) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if update.err != nil {
		g.subError[update.index] = update.err.Error()
		return
	}
	g.attachDetour(update.index, update.nodes)
	previous := g.pool.snapshots[update.index]
	g.pool.snapshots[update.index] = update.nodes
	if !update.updatedAt.IsZero() {
		g.subUpdated[update.index] = update.updatedAt
	} else {
		g.subUpdated[update.index] = time.Now()
	}
	g.subError[update.index] = ""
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

func (g *outputGraph) outputStatusAt(index int) control.OutputStatus {
	output := g.outputs[index]
	status := control.OutputStatus{
		Key:  outputLogKey(g.outputs, index),
		Type: output.Type,
	}
	if output.Detour != nil {
		status.Detour = outputLogKey(g.outputs, *output.Detour)
	}
	if len(output.References) > 0 {
		status.References = make([]string, 0, len(output.References))
		for _, ref := range output.References {
			status.References = append(status.References, outputLogKey(g.outputs, ref))
		}
	}
	g.mu.RLock()
	updated := g.subUpdated[index]
	subErr := g.subError[index]
	var staticCount int
	if g.pool != nil {
		if len(output.References) > 0 {
			staticCount = len(g.pool.merged(g.leaves[index]))
		} else {
			staticCount = len(g.pool.snapshots[index])
		}
	}
	g.mu.RUnlock()
	if !updated.IsZero() {
		ts := updated
		status.SubscriptionUpdatedAt = &ts
	}
	status.SubscriptionError = subErr

	if output.Selection != nil {
		status.Strategy = output.Selection.Name
		if provider, ok := output.Selection.Stage.(strategy.StatusProvider); ok {
			ps := provider.Status(false)
			status.ProbeType = ps.ProbeType
			status.UDPEnabled = ps.UDPEnabled
			status.Probing = ps.Probing
			status.Queued = ps.Queued
			status.Rounds = ps.Rounds
			if !ps.LastRoundEnd.IsZero() {
				ts := ps.LastRoundEnd
				status.LastRoundEnd = &ts
			}
			status.NodeCount = len(ps.Nodes)
			status.TCPHealthy = ps.TCPHealthy
			status.UDPHealthy = ps.UDPHealthy
			status.BestTCPNode = ps.BestTCPNode
			if ps.BestTCPNode != "" {
				status.BestTCPLatencyMS = durationMS(ps.BestTCPLatency)
			}
			status.BestDownloadNode = ps.BestDownloadNode
			status.BestDownloadBytesPerSec = ps.BestDownloadBytesPerSec
			return status
		}
	}
	status.NodeCount = staticCount
	return status
}

func (g *outputGraph) outputsStatus() []control.OutputStatus {
	if g == nil {
		return nil
	}
	result := make([]control.OutputStatus, 0, len(g.reachable))
	for _, index := range g.reachable {
		result = append(result, g.outputStatusAt(index))
	}
	return result
}

func (g *outputGraph) nodesStatus(outputKey string, includeHistory bool) ([]control.NodeStatus, error) {
	if g == nil {
		if outputKey != "" {
			return nil, fmt.Errorf("%w: unknown output %q", control.ErrNotFound, outputKey)
		}
		return nil, nil
	}
	var targets []int
	if outputKey != "" {
		idx, ok := g.indices[outputKey]
		if !ok {
			return nil, fmt.Errorf("%w: unknown output %q", control.ErrNotFound, outputKey)
		}
		targets = []int{idx}
	} else {
		targets = g.reachable
	}

	var result []control.NodeStatus
	for _, idx := range targets {
		output := g.outputs[idx]
		key := outputLogKey(g.outputs, idx)
		if output.Selection != nil {
			if provider, ok := output.Selection.Stage.(strategy.StatusProvider); ok {
				ps := provider.Status(includeHistory)
				for _, n := range ps.Nodes {
					node := control.NodeStatus{
						OutputKey: key,
						Name:      n.Name,
						Type:      n.Type,
						Endpoint:  n.Endpoint,
						Detour:    n.Detour,
						TCP:       convertProtocolHealth(n.TCP),
					}
					if n.UDP != nil {
						node.UDP = convertProtocolHealth(*n.UDP)
					}
					result = append(result, node)
				}
				continue
			}
		}
		g.mu.RLock()
		var nodes []outbound.Node
		if g.pool != nil {
			if len(output.References) > 0 {
				nodes = g.pool.merged(g.leaves[idx])
			} else {
				nodes = slices.Clone(g.pool.snapshots[idx])
			}
		}
		g.mu.RUnlock()
		for _, n := range nodes {
			var endpoint string
			if n.Config.Host != "" && n.Config.Port != 0 {
				endpoint = n.Config.Endpoint()
			}
			var detour string
			if n.Detour != nil {
				detour = n.Detour.Key
			}
			result = append(result, control.NodeStatus{
				OutputKey: key,
				Name:      n.Config.Label(),
				Type:      n.Config.Type,
				Endpoint:  endpoint,
				Detour:    detour,
			})
		}
	}
	return result, nil
}

func (g *outputGraph) triggerProbe(ctx context.Context, outputKey string, wait bool) ([]control.OutputProbeTriggerResult, error) {
	if g == nil {
		if outputKey != "" {
			return nil, fmt.Errorf("%w: unknown output %q", control.ErrNotFound, outputKey)
		}
		return nil, nil
	}
	var targets []outputProbe
	if outputKey != "" {
		idx, ok := g.indices[outputKey]
		if !ok {
			return nil, fmt.Errorf("%w: unknown output %q", control.ErrNotFound, outputKey)
		}
		for _, p := range g.probes {
			if p.index == idx {
				targets = append(targets, p)
				break
			}
		}
		if len(targets) == 0 {
			return nil, fmt.Errorf("%w: output %q has no probe strategy configured", control.ErrBadRequest, outputKey)
		}
	} else {
		targets = slices.Clone(g.probes)
	}
	if len(targets) == 0 {
		return nil, nil
	}

	results := make([]control.OutputProbeTriggerResult, len(targets))
	var wg sync.WaitGroup
	for pos, p := range targets {
		wg.Go(func() {
			key := outputLogKey(g.outputs, p.index)
			trigger, ok := p.stage.(strategy.ProbeTrigger)
			if !ok {
				results[pos] = control.OutputProbeTriggerResult{
					OutputKey: key,
					Status:    "unsupported",
					Error:     "strategy does not support manual probing",
				}
				return
			}
			err := trigger.TriggerProbe(ctx, wait)
			st := g.outputStatusAt(p.index)
			res := control.OutputProbeTriggerResult{
				OutputKey:               key,
				Status:                  "queued",
				Rounds:                  st.Rounds,
				NodeCount:               st.NodeCount,
				TCPHealthy:              st.TCPHealthy,
				UDPHealthy:              st.UDPHealthy,
				BestTCPNode:             st.BestTCPNode,
				BestTCPLatencyMS:        st.BestTCPLatencyMS,
				BestDownloadNode:        st.BestDownloadNode,
				BestDownloadBytesPerSec: st.BestDownloadBytesPerSec,
			}
			if wait {
				res.Status = "completed"
			}
			if err != nil {
				res.Status = "failed"
				res.Error = err.Error()
			}
			results[pos] = res
		})
	}
	wg.Wait()
	return results, nil
}

func (g *outputGraph) refreshSubscriptions(ctx context.Context, outputKey string) ([]control.SubscriptionRefreshResult, error) {
	if g == nil {
		if outputKey != "" {
			return nil, fmt.Errorf("%w: unknown output %q", control.ErrNotFound, outputKey)
		}
		return nil, nil
	}
	g.mu.RLock()
	pool := g.pool
	g.mu.RUnlock()
	if pool == nil {
		return nil, fmt.Errorf("%w: outputs are not loaded yet", control.ErrUnavailable)
	}

	var targets []int
	if outputKey != "" {
		idx, ok := g.indices[outputKey]
		if !ok {
			return nil, fmt.Errorf("%w: unknown output %q", control.ErrNotFound, outputKey)
		}
		if g.outputs[idx].Subscription.URL == "" {
			return nil, fmt.Errorf("%w: output %q is not a url subscription output", control.ErrBadRequest, outputKey)
		}
		targets = []int{idx}
	} else {
		for _, idx := range g.reachable {
			if g.outputs[idx].Subscription.URL != "" {
				targets = append(targets, idx)
			}
		}
	}
	if len(targets) == 0 {
		return nil, nil
	}

	results := make([]control.SubscriptionRefreshResult, len(targets))
	var wg sync.WaitGroup
	for pos, idx := range targets {
		wg.Go(func() {
			key := outputLogKey(g.outputs, idx)
			nodes, skipped, err := pool.loadSubscription(ctx, idx, false)
			if err != nil {
				g.publish(outputUpdate{index: idx, err: err})
				results[pos] = control.SubscriptionRefreshResult{
					OutputKey: key,
					Skipped:   skipped,
					Error:     err.Error(),
				}
				return
			}
			now := time.Now()
			g.publish(outputUpdate{index: idx, nodes: nodes, updatedAt: now})
			results[pos] = control.SubscriptionRefreshResult{
				OutputKey: key,
				Nodes:     len(nodes),
				Skipped:   skipped,
				UpdatedAt: &now,
			}
		})
	}
	wg.Wait()
	return results, nil
}

func convertProtocolHealth(s strategy.ProtocolHealthSnapshot) *control.ProtocolHealthStatus {
	out := &control.ProtocolHealthStatus{
		Tested:              s.Tested,
		Healthy:             s.Healthy,
		Eligible:            s.Eligible,
		LatencyMS:           durationMS(s.Latency),
		ConnectLatencyMS:    durationMS(s.Metrics.ConnectLatency),
		HandshakeLatencyMS:  durationMS(s.Metrics.HandshakeLatency),
		RTTMinMS:            durationMS(s.Metrics.RTTMin),
		RTTAvgMS:            durationMS(s.Metrics.RTTAvg),
		RTTMedianMS:         durationMS(s.Metrics.RTTMedian),
		RTTP95MS:            durationMS(s.Metrics.RTTP95),
		RTTMaxMS:            durationMS(s.Metrics.RTTMax),
		JitterMS:            durationMS(s.Metrics.Jitter),
		DownloadBytesPerSec: s.Metrics.DownloadBytesPerSec,
		UploadBytesPerSec:   s.Metrics.UploadBytesPerSec,
		FailedTimes:         s.FailedTimes,
	}
	if !s.Metrics.BandwidthMeasuredAt.IsZero() {
		ts := s.Metrics.BandwidthMeasuredAt
		out.BandwidthMeasuredAt = &ts
	}
	if !s.RecoveredAt.IsZero() {
		ts := s.RecoveredAt
		out.RecoveredAt = &ts
	}
	if len(s.History) > 0 {
		out.History = make([]control.DelaySampleStatus, 0, len(s.History))
		for _, sample := range s.History {
			out.History = append(out.History, control.DelaySampleStatus{
				Time:                sample.Time,
				OK:                  sample.OK,
				LatencyMS:           durationMS(sample.Latency),
				JitterMS:            durationMS(sample.Jitter),
				DownloadBytesPerSec: sample.DownloadBytesPerSec,
				UploadBytesPerSec:   sample.UploadBytesPerSec,
			})
		}
	}
	return out
}

func durationMS(d time.Duration) float64 {
	if d <= 0 {
		return 0
	}
	return float64(d) / float64(time.Millisecond)
}
