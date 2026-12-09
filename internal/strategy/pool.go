package strategy

import (
	"cmp"
	"context"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"proxy-selector/internal/outbound"
	"proxy-selector/internal/speedtest"
)

type probeReason string

const (
	probeReasonInitial  probeReason = "initial"
	probeReasonUpdate   probeReason = "update"
	probeReasonInterval probeReason = "interval"
	probeReasonLazy     probeReason = "lazy"
	probeReasonUpstream probeReason = "upstream"
	probeReasonFailed   probeReason = "failed_threshold"
	probeReasonManual   probeReason = "manual"
)

type ProbeMetrics struct {
	Latency             time.Duration
	ConnectLatency      time.Duration
	HandshakeLatency    time.Duration
	RTTMin              time.Duration
	RTTAvg              time.Duration
	RTTMedian           time.Duration
	RTTP95              time.Duration
	RTTMax              time.Duration
	Jitter              time.Duration
	DownloadBytesPerSec uint64
	UploadBytesPerSec   uint64
	BandwidthMeasuredAt time.Time
}

type DelaySample struct {
	Time                time.Time
	Latency             time.Duration
	Jitter              time.Duration
	DownloadBytesPerSec uint64
	UploadBytesPerSec   uint64
	OK                  bool
}

type health struct {
	tested      bool
	healthy     bool
	latency     time.Duration
	metrics     ProbeMetrics
	recoveredAt time.Time
}

// A member survives refreshes of the same node and its prefix candidates.
// Its address identifies that membership.
type member struct {
	node        outbound.Node
	health      [protocolCount]health
	failedTimes [protocolCount]int
	history     [protocolCount][]DelaySample
}

type probeTarget struct {
	member *member
	node   outbound.Node
}

type probePool struct {
	options        ProbeOptions
	compiled       compiledProbe
	changed        chan struct{}
	maxLatency     time.Duration
	minBandwidth   uint64
	forcedCooldown time.Duration
	touched        atomic.Bool

	mu              sync.RWMutex
	outputKey       string
	members         map[outbound.NodeKey]*member
	ordered         []*member
	queued          bool
	queuedReason    probeReason
	probing         bool
	rounds          uint64
	lastRoundEnd    time.Time
	lastForcedProbe time.Time
	roundDone       chan struct{}
	observer        func()
}

func newProbePool(options ProbeOptions) (*probePool, error) {
	compiled, err := options.validate()
	if err != nil {
		return nil, err
	}
	return &probePool{
		options:        options,
		compiled:       compiled,
		changed:        make(chan struct{}, 1),
		forcedCooldown: max(options.Timeout, 5*time.Second),
		roundDone:      make(chan struct{}),
	}, nil
}

func (p *probePool) SetOutputKey(key string) {
	p.mu.Lock()
	p.outputKey = key
	p.mu.Unlock()
}

func (p *probePool) effectiveProtocol(protocol Protocol) Protocol {
	if !p.compiled.udpEnabled && protocol == UDP {
		return TCP
	}
	return protocol
}

func (p *probePool) UpdateNodes(nodes []outbound.Node) {
	p.mu.Lock()
	members := make(map[outbound.NodeKey]*member, len(nodes))
	ordered := make([]*member, 0, len(nodes))
	for _, node := range nodes {
		key := node.Key()
		if _, exists := members[key]; exists {
			continue
		}
		entry := p.members[key]
		if entry == nil || entry.node.Detour != node.Detour {
			entry = &member{node: node}
		} else {
			entry.node.Config.Name = node.Config.Name
		}
		members[key] = entry
		ordered = append(ordered, entry)
	}
	p.members, p.ordered = members, ordered
	if !p.options.Lazy || p.touched.Load() {
		reason := probeReasonUpdate
		if p.rounds == 0 {
			reason = probeReasonInitial
		}
		p.queueProbeLocked(reason)
	}
	p.mu.Unlock()
}

func (p *probePool) QueueProbe() {
	p.mu.Lock()
	p.queueProbeLocked(probeReasonUpstream)
	p.mu.Unlock()
}

// EnsureProbed wakes a lazy pool before waiting for an initial or fresh TCP path.
func (p *probePool) EnsureProbed() {
	p.touched.Store(true)
	now := time.Now()
	p.mu.Lock()
	if len(p.ordered) > 0 && !p.probing && !p.queued &&
		(p.rounds == 0 || (p.options.Lazy && p.options.Interval > 0 && !p.lastRoundEnd.IsZero() && now.Sub(p.lastRoundEnd) >= p.options.Interval)) {
		reason := probeReasonInitial
		if p.rounds > 0 {
			reason = probeReasonLazy
		}
		p.queueProbeLocked(reason)
	}
	p.mu.Unlock()
}

func (p *probePool) Touch() {
	p.touch(time.Now())
}

func (p *probePool) touch(now time.Time) {
	if !p.options.Lazy {
		return
	}
	p.touched.Store(true)
	p.mu.RLock()
	needProbe := len(p.ordered) > 0 && !p.probing && !p.queued &&
		(p.rounds == 0 || (p.options.Interval > 0 && !p.lastRoundEnd.IsZero() && now.Sub(p.lastRoundEnd) >= p.options.Interval))
	p.mu.RUnlock()
	if !needProbe {
		return
	}
	p.mu.Lock()
	if len(p.ordered) > 0 && !p.probing && !p.queued &&
		(p.rounds == 0 || (p.options.Interval > 0 && !p.lastRoundEnd.IsZero() && now.Sub(p.lastRoundEnd) >= p.options.Interval)) {
		p.queueProbeLocked(probeReasonLazy)
	}
	p.mu.Unlock()
}

func (p *probePool) queueProbeLocked(reason probeReason) {
	p.queued = true
	if p.queuedReason == "" || reason == probeReasonManual || reason == probeReasonFailed || reason == probeReasonUpdate {
		p.queuedReason = reason
	}
	select {
	case p.changed <- struct{}{}:
	default:
	}
}

// SetProbeObserver registers a callback notified whenever a TCP node becomes
// eligible or a probe round completes.
func (p *probePool) SetProbeObserver(fn func()) {
	p.mu.Lock()
	p.observer = fn
	p.mu.Unlock()
}

// ProbeSettled reports whether this pool has no nodes or has completed at
// least one probe round with no probe currently running or queued.
func (p *probePool) ProbeSettled() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if len(p.ordered) == 0 {
		return true
	}
	return p.rounds > 0 && !p.probing && !p.queued
}

func (p *probePool) Run(ctx context.Context, onHealthChange ...func()) {
	// UpdateNodes queues the first round before Run starts (unless lazy).
	// Updates during a round coalesce into one follow-up against the latest pool.
	var timer *time.Timer
	var timerCh <-chan time.Time
	if p.options.Interval > 0 {
		timer = time.NewTimer(p.options.Interval)
		defer timer.Stop()
		timerCh = timer.C
	}
	for ctx.Err() == nil {
		var reason probeReason
		select {
		case <-ctx.Done():
			return
		case <-p.changed:
			p.mu.Lock()
			reason = p.queuedReason
			p.queuedReason = ""
			p.probing = true
			p.queued = false
			p.mu.Unlock()
			if p.options.Lazy {
				p.touched.Store(false)
			}
		case <-timerCh:
			if p.options.Lazy && !p.touched.Swap(false) {
				timer.Reset(p.options.Interval)
				continue
			}
			reason = probeReasonInterval
			p.mu.Lock()
			p.probing = true
			p.queued = false
			p.queuedReason = ""
			p.mu.Unlock()
		}
		if reason == "" {
			reason = probeReasonInterval
		}

		roundStart := time.Now()
		changed := p.probeRound(ctx)
		roundDuration := time.Since(roundStart)
		if changed && ctx.Err() == nil {
			for _, notify := range onHealthChange {
				notify()
			}
		}

		p.mu.Lock()
		p.rounds++
		p.lastRoundEnd = time.Now()
		p.probing = false
		if p.roundDone != nil {
			close(p.roundDone)
			p.roundDone = make(chan struct{})
		}
		observer := p.observer
		p.mu.Unlock()

		if ctx.Err() == nil {
			p.logRoundSummary(reason, roundDuration)
		}
		if observer != nil {
			observer()
		}
		if timer != nil {
			timer.Reset(p.options.Interval)
		}
	}
}

func (p *probePool) probeRound(ctx context.Context) bool {
	p.mu.RLock()
	outputKey := p.outputKey
	targets := make([]probeTarget, 0, len(p.ordered))
	for _, entry := range p.ordered {
		targets = append(targets, probeTarget{member: entry, node: entry.node})
	}
	p.mu.RUnlock()

	if len(targets) == 0 {
		return false
	}
	if p.compiled.probeType == ProbeTypeSpeedtest {
		return p.probeRoundSpeedtest(ctx, outputKey, targets)
	}
	return p.probeRoundHTTP(ctx, outputKey, targets)
}

func (p *probePool) probeRoundHTTP(ctx context.Context, outputKey string, targets []probeTarget) bool {
	protocols := []Protocol{TCP}
	if p.compiled.udpEnabled {
		protocols = []Protocol{TCP, UDP}
	}

	jobs := make(chan probeTarget)
	var healthChanged atomic.Bool
	var workers sync.WaitGroup
	for range min(p.compiled.concurrency, len(targets)) {
		workers.Go(func() {
			for target := range jobs {
				for _, protocol := range protocols {
					if ctx.Err() != nil {
						return
					}
					if !p.isCurrent(target) {
						break
					}
					var latency time.Duration
					var err error
					if protocol == TCP {
						latency, err = p.measureHTTP(ctx, target.node)
					} else {
						latency, err = p.measureUDP(ctx, target.node)
					}
					if ctx.Err() != nil {
						return
					}
					metrics := ProbeMetrics{Latency: latency}
					p.recordAndLog(outputKey, target, protocol, metrics, err, &healthChanged)
				}
			}
		})
	}
sendJobs:
	for _, target := range targets {
		select {
		case jobs <- target:
		case <-ctx.Done():
			break sendJobs
		}
	}
	close(jobs)
	workers.Wait()
	return healthChanged.Load()
}

type bandwidthJob struct {
	target probeTarget
	rtt    ProbeMetrics
}

func (p *probePool) probeRoundSpeedtest(ctx context.Context, outputKey string, targets []probeTarget) bool {
	var healthChanged atomic.Bool
	hasBWConfig := p.compiled.downloadEnabled || p.compiled.uploadEnabled

	// Single-node fast path: run RTT + bandwidth on one connection without interference.
	if len(targets) == 1 {
		target := targets[0]
		if ctx.Err() != nil || !p.isCurrent(target) {
			return false
		}
		needsBW, prevDown, prevUp, prevAt := p.needsBandwidth(target, time.Now())
		var metrics ProbeMetrics
		var err error
		if needsBW {
			metrics, err = p.measureSpeedtestAll(ctx, target.node)
		} else {
			metrics, err = p.measureSpeedtestRTT(ctx, target.node)
			if err == nil && hasBWConfig {
				metrics.DownloadBytesPerSec = prevDown
				metrics.UploadBytesPerSec = prevUp
				metrics.BandwidthMeasuredAt = prevAt
			}
		}
		if ctx.Err() != nil {
			return false
		}
		p.recordAndLog(outputKey, target, TCP, metrics, err, &healthChanged)
		if p.compiled.udpEnabled && ctx.Err() == nil && p.isCurrent(target) {
			udpLat, udpErr := p.measureUDP(ctx, target.node)
			if ctx.Err() == nil {
				p.recordAndLog(outputKey, target, UDP, ProbeMetrics{Latency: udpLat}, udpErr, &healthChanged)
			}
		}
		return healthChanged.Load()
	}

	// Phase A: run unloaded RTT/jitter probes (and optional UDP DNS) concurrently across all nodes.
	rttJobs := make(chan probeTarget)
	var bwMu sync.Mutex
	var bwJobs []bandwidthJob
	var phaseA sync.WaitGroup
	for range min(p.compiled.concurrency, len(targets)) {
		phaseA.Go(func() {
			for target := range rttJobs {
				if ctx.Err() != nil {
					return
				}
				if !p.isCurrent(target) {
					continue
				}
				rttMetrics, err := p.measureSpeedtestRTT(ctx, target.node)
				if ctx.Err() != nil {
					return
				}
				if err != nil {
					p.recordAndLog(outputKey, target, TCP, rttMetrics, err, &healthChanged)
				} else {
					needsBW, prevDown, prevUp, prevAt := p.needsBandwidth(target, time.Now())
					if needsBW {
						bwMu.Lock()
						bwJobs = append(bwJobs, bandwidthJob{target: target, rtt: rttMetrics})
						bwMu.Unlock()
					} else {
						if hasBWConfig {
							rttMetrics.DownloadBytesPerSec = prevDown
							rttMetrics.UploadBytesPerSec = prevUp
							rttMetrics.BandwidthMeasuredAt = prevAt
						}
						p.recordAndLog(outputKey, target, TCP, rttMetrics, nil, &healthChanged)
					}
				}
				if p.compiled.udpEnabled && ctx.Err() == nil && p.isCurrent(target) {
					udpLat, udpErr := p.measureUDP(ctx, target.node)
					if ctx.Err() != nil {
						return
					}
					p.recordAndLog(outputKey, target, UDP, ProbeMetrics{Latency: udpLat}, udpErr, &healthChanged)
				}
			}
		})
	}
sendPhaseA:
	for _, target := range targets {
		select {
		case rttJobs <- target:
		case <-ctx.Done():
			break sendPhaseA
		}
	}
	close(rttJobs)
	phaseA.Wait()

	if len(bwJobs) == 0 || ctx.Err() != nil {
		return healthChanged.Load()
	}

	// Phase B: test healthy nodes' bandwidth sorted by fastest RTT first, bounded by bandwidth_concurrency.
	slices.SortStableFunc(bwJobs, func(a, b bandwidthJob) int {
		return cmp.Compare(a.rtt.Latency, b.rtt.Latency)
	})
	bwCh := make(chan bandwidthJob)
	var phaseB sync.WaitGroup
	for range min(p.compiled.bandwidthConcurrency, len(bwJobs)) {
		phaseB.Go(func() {
			for job := range bwCh {
				if ctx.Err() != nil {
					return
				}
				if !p.isCurrent(job.target) {
					continue
				}
				bwMetrics, err := p.measureSpeedtestBandwidth(ctx, job.target.node)
				if ctx.Err() != nil {
					return
				}
				combined := job.rtt
				if err == nil {
					combined.DownloadBytesPerSec = bwMetrics.DownloadBytesPerSec
					combined.UploadBytesPerSec = bwMetrics.UploadBytesPerSec
					combined.BandwidthMeasuredAt = bwMetrics.BandwidthMeasuredAt
				}
				p.recordAndLog(outputKey, job.target, TCP, combined, err, &healthChanged)
			}
		})
	}
sendPhaseB:
	for _, job := range bwJobs {
		select {
		case bwCh <- job:
		case <-ctx.Done():
			break sendPhaseB
		}
	}
	close(bwCh)
	phaseB.Wait()
	return healthChanged.Load()
}

func (p *probePool) needsBandwidth(target probeTarget, now time.Time) (bool, uint64, uint64, time.Time) {
	if !p.compiled.downloadEnabled && !p.compiled.uploadEnabled {
		return false, 0, 0, time.Time{}
	}
	if p.compiled.bandwidthInterval <= 0 {
		return true, 0, 0, time.Time{}
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	entry := p.members[target.node.Key()]
	if entry == nil || entry != target.member {
		return false, 0, 0, time.Time{}
	}
	prev := entry.health[TCP]
	if prev.healthy && !prev.metrics.BandwidthMeasuredAt.IsZero() && now.Sub(prev.metrics.BandwidthMeasuredAt) < p.compiled.bandwidthInterval {
		return false, prev.metrics.DownloadBytesPerSec, prev.metrics.UploadBytesPerSec, prev.metrics.BandwidthMeasuredAt
	}
	return true, 0, 0, time.Time{}
}

func (p *probePool) recordAndLog(outputKey string, target probeTarget, protocol Protocol, metrics ProbeMetrics, err error, healthChanged *atomic.Bool) {
	current, changed, transitioned := p.recordMetrics(target, protocol, metrics, err == nil, time.Now())
	if changed {
		healthChanged.Store(true)
	}
	if !current {
		return
	}
	isSpeedtestTCP := p.compiled.probeType == ProbeTypeSpeedtest && protocol == TCP
	if transitioned {
		attrs := []any{
			"output_key", outputKey,
			"node", target.node.Config.Label(),
			"protocol", protocol,
			"healthy", err == nil,
			"latency", metrics.Latency,
		}
		if isSpeedtestTCP && err == nil {
			attrs = append(attrs, "jitter", metrics.Jitter)
			if metrics.DownloadBytesPerSec > 0 {
				attrs = append(attrs, "download", speedtest.FormatBandwidth(metrics.DownloadBytesPerSec))
			}
			if metrics.UploadBytesPerSec > 0 {
				attrs = append(attrs, "upload", speedtest.FormatBandwidth(metrics.UploadBytesPerSec))
			}
		}
		if err != nil {
			attrs = append(attrs, "error", err)
		}
		slog.Info("node health changed", attrs...)
	}
	if isSpeedtestTCP {
		debugAttrs := []any{
			"output_key", outputKey,
			"node", target.node.Config.Label(),
			"protocol", protocol,
			"connect_latency", metrics.ConnectLatency,
			"handshake_latency", metrics.HandshakeLatency,
			"rtt_min", metrics.RTTMin,
			"rtt_avg", metrics.RTTAvg,
			"rtt_p50", metrics.RTTMedian,
			"rtt_p95", metrics.RTTP95,
			"rtt_max", metrics.RTTMax,
			"jitter", metrics.Jitter,
		}
		if metrics.DownloadBytesPerSec > 0 {
			debugAttrs = append(debugAttrs, "download", speedtest.FormatBandwidth(metrics.DownloadBytesPerSec))
		}
		if metrics.UploadBytesPerSec > 0 {
			debugAttrs = append(debugAttrs, "upload", speedtest.FormatBandwidth(metrics.UploadBytesPerSec))
		}
		debugAttrs = append(debugAttrs, "error", err)
		slog.Debug("node probe", debugAttrs...)
		return
	}
	slog.Debug("node probe",
		"output_key", outputKey,
		"node", target.node.Config.Label(),
		"protocol", protocol,
		"latency", metrics.Latency,
		"error", err)
}

func (p *probePool) logRoundSummary(reason probeReason, duration time.Duration) {
	p.mu.RLock()
	outputKey := p.outputKey
	total := len(p.ordered)
	var tcpHealthy, udpHealthy int
	var bestTCPNode, bestUDPNode, bestBWNode string
	var bestTCPLatency, bestUDPLatency time.Duration
	var bestDownload uint64
	for _, entry := range p.ordered {
		if h := entry.health[TCP]; p.eligible(TCP, h) {
			tcpHealthy++
			if bestTCPNode == "" || h.latency < bestTCPLatency {
				bestTCPNode = entry.node.Config.Label()
				bestTCPLatency = h.latency
			}
			if h.metrics.DownloadBytesPerSec > bestDownload {
				bestDownload = h.metrics.DownloadBytesPerSec
				bestBWNode = entry.node.Config.Label()
			}
		}
		if p.compiled.udpEnabled {
			if h := entry.health[UDP]; p.eligible(UDP, h) && (p.minBandwidth == 0 || entry.health[TCP].metrics.DownloadBytesPerSec >= p.minBandwidth) {
				udpHealthy++
				if bestUDPNode == "" || h.latency < bestUDPLatency {
					bestUDPNode = entry.node.Config.Label()
					bestUDPLatency = h.latency
				}
			}
		}
	}
	p.mu.RUnlock()

	attrs := []any{
		"output_key", outputKey,
		"probe_type", p.compiled.probeType,
		"reason", string(reason),
		"nodes", total,
		"tcp_healthy", tcpHealthy,
		"duration", duration,
	}
	if bestTCPNode != "" {
		attrs = append(attrs, "best_tcp_node", bestTCPNode, "best_tcp_latency", bestTCPLatency)
	}
	if bestBWNode != "" && bestDownload > 0 {
		attrs = append(attrs, "best_download_node", bestBWNode, "best_download", speedtest.FormatBandwidth(bestDownload))
	}
	if p.compiled.udpEnabled {
		attrs = append(attrs, "udp_healthy", udpHealthy)
		if bestUDPNode != "" {
			attrs = append(attrs, "best_udp_node", bestUDPNode, "best_udp_latency", bestUDPLatency)
		}
	}
	slog.Info("output probe completed", attrs...)
}

func (p *probePool) isCurrent(target probeTarget) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.members[target.node.Key()] == target.member
}

func (p *probePool) record(target probeTarget, protocol Protocol, latency time.Duration, ok bool, now time.Time) (current, changed, transitioned bool) {
	return p.recordMetrics(target, protocol, ProbeMetrics{Latency: latency}, ok, now)
}

func (p *probePool) recordMetrics(target probeTarget, protocol Protocol, metrics ProbeMetrics, ok bool, now time.Time) (current, changed, transitioned bool) {
	p.mu.Lock()
	entry := p.members[target.node.Key()]
	if entry == nil || entry != target.member {
		p.mu.Unlock()
		return false, false, false
	}
	prev := entry.health[protocol]
	history := append(entry.history[protocol], DelaySample{
		Time:                now,
		Latency:             metrics.Latency,
		Jitter:              metrics.Jitter,
		DownloadBytesPerSec: metrics.DownloadBytesPerSec,
		UploadBytesPerSec:   metrics.UploadBytesPerSec,
		OK:                  ok,
	})
	if len(history) > defaultMaxDelayHistory {
		history = slices.Clone(history[len(history)-defaultMaxDelayHistory:])
	}
	next := health{
		tested:  true,
		healthy: ok,
	}
	if ok {
		next.latency = metrics.Latency
		next.metrics = metrics
		switch {
		case prev.healthy:
			next.recoveredAt = prev.recoveredAt
		case prev.tested:
			next.recoveredAt = now
		}
	}
	entry.health[protocol] = next
	entry.failedTimes[protocol] = 0
	entry.history[protocol] = history
	becameEligibleTCP := protocol == TCP && p.eligible(TCP, next) && !p.eligible(TCP, prev)
	observer := p.observer
	changed = prev.healthy != next.healthy || p.eligible(protocol, prev) != p.eligible(protocol, next)
	transitioned = !prev.tested || prev.healthy != next.healthy
	p.mu.Unlock()
	if becameEligibleTCP && observer != nil {
		observer()
	}
	return true, changed, transitioned
}

func (p *probePool) recordSuccess(candidate Candidate, request Request) {
	proto := p.effectiveProtocol(request.Protocol)
	if proto >= protocolCount {
		return
	}
	p.mu.Lock()
	entry := p.members[candidate.Node.Key()]
	if entry != nil && entry == candidate.member {
		entry.failedTimes[proto] = 0
	}
	p.mu.Unlock()
}

func (p *probePool) recordFailure(candidate Candidate, request Request) {
	if p.options.MaxFailedTimes <= 0 {
		return
	}
	proto := p.effectiveProtocol(request.Protocol)
	if proto >= protocolCount {
		return
	}
	now := time.Now()
	var triggered bool
	var outputKey string
	var count int
	p.mu.Lock()
	entry := p.members[candidate.Node.Key()]
	if entry != nil && entry == candidate.member {
		entry.failedTimes[proto]++
		count = entry.failedTimes[proto]
		if count >= p.options.MaxFailedTimes {
			if !p.probing && !p.queued && (p.lastForcedProbe.IsZero() || now.Sub(p.lastForcedProbe) >= p.forcedCooldown) {
				entry.failedTimes[proto] = 0
				p.lastForcedProbe = now
				p.queueProbeLocked(probeReasonFailed)
				triggered = true
				outputKey = p.outputKey
			}
		}
	}
	p.mu.Unlock()
	if triggered {
		slog.Info("forced output probe triggered",
			"output_key", outputKey,
			"node", candidate.Node.Config.Label(),
			"protocol", proto,
			"failed_times", count)
	}
}

func (p *probePool) attachFeedback(request Request, selection Selection) Selection {
	if request.ReadOnly || len(selection.Candidates) == 0 || p.options.MaxFailedTimes <= 0 {
		return selection
	}
	prevSuccess := selection.OnSuccess
	selection.OnSuccess = func(candidate Candidate) {
		p.recordSuccess(candidate, request)
		if prevSuccess != nil {
			prevSuccess(candidate)
		}
	}
	prevFailure := selection.OnFailure
	selection.OnFailure = func(candidate Candidate) {
		p.recordFailure(candidate, request)
		if prevFailure != nil {
			prevFailure(candidate)
		}
	}
	return selection
}

func (p *probePool) candidates(request Request, previous []Candidate) []Candidate {
	if request.Protocol >= protocolCount {
		return nil
	}
	proto := p.effectiveProtocol(request.Protocol)
	p.mu.RLock()
	defer p.mu.RUnlock()
	count := len(p.ordered)
	if previous != nil {
		count = len(previous)
	}
	candidates := make([]Candidate, 0, count)
	for i := range count {
		var entry *member
		if previous == nil {
			entry = p.ordered[i]
		} else {
			entry = p.members[previous[i].Node.Key()]
		}
		if entry != nil && p.matches(entry, request) {
			node := entry.node
			if previous != nil {
				node = previous[i].Node
			}
			h := entry.health[proto]
			if proto == UDP && p.compiled.udpEnabled {
				h.metrics.DownloadBytesPerSec = entry.health[TCP].metrics.DownloadBytesPerSec
				h.metrics.UploadBytesPerSec = entry.health[TCP].metrics.UploadBytesPerSec
				h.metrics.BandwidthMeasuredAt = entry.health[TCP].metrics.BandwidthMeasuredAt
			}
			candidates = append(candidates, Candidate{Node: node, member: entry, health: h})
		}
	}
	return candidates
}

func (p *probePool) isHealthy(candidate Candidate, request Request) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	entry := p.members[candidate.Node.Key()]
	return entry != nil && entry == candidate.member && p.matches(entry, request)
}

func (p *probePool) matches(m *member, request Request) bool {
	proto := p.effectiveProtocol(request.Protocol)
	if !p.eligible(proto, m.health[proto]) {
		return false
	}
	if request.RequireTCP && !m.health[TCP].healthy {
		return false
	}
	if proto == UDP && p.minBandwidth > 0 && m.health[TCP].metrics.DownloadBytesPerSec < p.minBandwidth {
		return false
	}
	return true
}

func (p *probePool) eligible(protocol Protocol, h health) bool {
	if !h.healthy {
		return false
	}
	if p.maxLatency > 0 && h.latency > p.maxLatency {
		return false
	}
	if protocol == TCP && p.minBandwidth > 0 && h.metrics.DownloadBytesPerSec < p.minBandwidth {
		return false
	}
	return true
}
