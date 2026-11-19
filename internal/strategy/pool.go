package strategy

import (
	"context"
	"log/slog"
	"net/netip"
	"sync"
	"time"

	"proxy-selector/internal/outbound"
	"proxy-selector/internal/subscription"
)

const probeWorkers = 8

type health struct {
	tested      bool
	healthy     bool
	latency     time.Duration
	recoveredAt time.Time
}

// A member survives a refresh only while the same connection configuration
// remains in the subscription. Its address identifies that membership.
type member struct {
	node   outbound.Node
	health [protocolCount]health
}

type probeTarget struct {
	member *member
	node   outbound.Node
}

type probePool struct {
	options ProbeOptions
	dns     netip.AddrPort
	changed chan struct{}

	mu      sync.RWMutex
	members map[subscription.Node]*member
	ordered []*member
}

func newProbePool(options ProbeOptions) (*probePool, error) {
	dns, err := options.validate()
	if err != nil {
		return nil, err
	}
	return &probePool{options: options, dns: dns, changed: make(chan struct{}, 1)}, nil
}

func (p *probePool) UpdateNodes(nodes []outbound.Node) {
	p.mu.Lock()
	members := make(map[subscription.Node]*member, len(nodes))
	ordered := make([]*member, 0, len(nodes))
	for _, node := range nodes {
		key := node.Config.Key()
		if _, exists := members[key]; exists {
			continue
		}
		entry := p.members[key]
		if entry == nil {
			entry = &member{node: node}
		} else {
			entry.node.Config.Name = node.Config.Name
		}
		members[key] = entry
		ordered = append(ordered, entry)
	}
	p.members, p.ordered = members, ordered
	p.mu.Unlock()

	select {
	case p.changed <- struct{}{}:
	default:
	}
}

func (p *probePool) Run(ctx context.Context) {
	// UpdateNodes queues the first round before Run starts. Updates during a
	// round coalesce into one follow-up against the latest pool.
	timer := time.NewTimer(p.options.Interval)
	defer timer.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-p.changed:
		case <-timer.C:
		}
		p.probeRound(ctx)
		timer.Reset(p.options.Interval)
	}
}

func (p *probePool) probeRound(ctx context.Context) {
	p.mu.RLock()
	targets := make([]probeTarget, 0, len(p.ordered))
	for _, entry := range p.ordered {
		targets = append(targets, probeTarget{member: entry, node: entry.node})
	}
	p.mu.RUnlock()

	jobs := make(chan probeTarget)
	var workers sync.WaitGroup
	for range min(probeWorkers, len(targets)) {
		workers.Go(func() {
			for target := range jobs {
				for protocol := TCP; protocol < protocolCount; protocol++ {
					if ctx.Err() != nil {
						return
					}
					if !p.isCurrent(target) {
						break
					}
					latency, err := p.measure(ctx, target.node.Dialer, protocol)
					if ctx.Err() == nil && p.record(target, protocol, latency, err == nil, time.Now()) {
						slog.Debug("node probe", "node", target.node.Config.Label(),
							"protocol", protocol, "latency", latency, "error", err)
					}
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
}

func (p *probePool) isCurrent(target probeTarget) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.members[target.node.Config.Key()] == target.member
}

func (p *probePool) record(target probeTarget, protocol Protocol, latency time.Duration, ok bool, now time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.members[target.node.Config.Key()]
	if entry == nil || entry != target.member {
		return false
	}
	prev := entry.health[protocol]
	next := health{tested: true, healthy: ok}
	if ok {
		next.latency = latency
		switch {
		case prev.healthy:
			next.latency = prev.latency + (latency-prev.latency)/5
			next.recoveredAt = prev.recoveredAt
		case prev.tested:
			next.recoveredAt = now
		}
	}
	entry.health[protocol] = next
	return true
}

func (p *probePool) candidates(protocol Protocol) []Candidate {
	if protocol >= protocolCount {
		return nil
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	candidates := make([]Candidate, 0, len(p.ordered))
	for _, entry := range p.ordered {
		health := entry.health[protocol]
		if health.healthy {
			candidates = append(candidates, Candidate{Node: entry.node, member: entry, health: health})
		}
	}
	return candidates
}

func (p *probePool) isHealthy(candidate Candidate, protocol Protocol) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	entry := p.members[candidate.Node.Config.Key()]
	return entry != nil && entry == candidate.member && entry.health[protocol].healthy
}
