package strategy

import (
	"context"
	"slices"
	"time"
)

// StatusProvider exposes a read-only snapshot of a strategy pool's probe state and node metrics.
type StatusProvider interface {
	Status(includeHistory bool) PoolStatus
}

// ProbeTrigger queues an immediate on-demand probe round, optionally waiting for completion.
type ProbeTrigger interface {
	TriggerProbe(ctx context.Context, wait bool) error
}

type ProtocolHealthSnapshot struct {
	Tested      bool
	Healthy     bool
	Eligible    bool
	Latency     time.Duration
	Metrics     ProbeMetrics
	FailedTimes int
	RecoveredAt time.Time
	History     []DelaySample
}

type NodeSnapshot struct {
	Name     string
	Type     string
	Endpoint string
	Detour   string
	TCP      ProtocolHealthSnapshot
	UDP      *ProtocolHealthSnapshot
}

type PoolStatus struct {
	ProbeType               string
	UDPEnabled              bool
	Probing                 bool
	Queued                  bool
	Rounds                  uint64
	LastRoundEnd            time.Time
	TCPHealthy              int
	UDPHealthy              int
	BestTCPNode             string
	BestTCPLatency          time.Duration
	BestDownloadNode        string
	BestDownloadBytesPerSec uint64
	Nodes                   []NodeSnapshot
}

func (p *probePool) Status(includeHistory bool) PoolStatus {
	p.mu.RLock()
	defer p.mu.RUnlock()

	status := PoolStatus{
		ProbeType:    p.compiled.probeType,
		UDPEnabled:   p.compiled.udpEnabled,
		Probing:      p.probing,
		Queued:       p.queued,
		Rounds:       p.rounds,
		LastRoundEnd: p.lastRoundEnd,
		Nodes:        make([]NodeSnapshot, 0, len(p.ordered)),
	}

	for _, entry := range p.ordered {
		cfg := entry.node.Config
		var endpoint string
		if cfg.Host != "" && cfg.Port != 0 {
			endpoint = cfg.Endpoint()
		}
		var detour string
		if entry.node.Detour != nil {
			detour = entry.node.Detour.Key
		}

		tcpH := entry.health[TCP]
		tcpEligible := p.eligible(TCP, tcpH)
		tcpSnap := ProtocolHealthSnapshot{
			Tested:      tcpH.tested,
			Healthy:     tcpH.healthy,
			Eligible:    tcpEligible,
			Latency:     tcpH.latency,
			Metrics:     tcpH.metrics,
			FailedTimes: entry.failedTimes[TCP],
			RecoveredAt: tcpH.recoveredAt,
		}
		if includeHistory && len(entry.history[TCP]) > 0 {
			tcpSnap.History = slices.Clone(entry.history[TCP])
		}
		if tcpEligible {
			status.TCPHealthy++
			if status.BestTCPNode == "" || tcpH.latency < status.BestTCPLatency {
				status.BestTCPNode = cfg.Label()
				status.BestTCPLatency = tcpH.latency
			}
			if tcpH.metrics.DownloadBytesPerSec > status.BestDownloadBytesPerSec {
				status.BestDownloadBytesPerSec = tcpH.metrics.DownloadBytesPerSec
				status.BestDownloadNode = cfg.Label()
			}
		}

		var udpSnap *ProtocolHealthSnapshot
		if p.compiled.udpEnabled {
			udpH := entry.health[UDP]
			udpEligible := p.eligible(UDP, udpH) && (p.minBandwidth == 0 || tcpH.metrics.DownloadBytesPerSec >= p.minBandwidth)
			snap := ProtocolHealthSnapshot{
				Tested:      udpH.tested,
				Healthy:     udpH.healthy,
				Eligible:    udpEligible,
				Latency:     udpH.latency,
				Metrics:     udpH.metrics,
				FailedTimes: entry.failedTimes[UDP],
				RecoveredAt: udpH.recoveredAt,
			}
			if includeHistory && len(entry.history[UDP]) > 0 {
				snap.History = slices.Clone(entry.history[UDP])
			}
			udpSnap = &snap
			if udpEligible {
				status.UDPHealthy++
			}
		}

		status.Nodes = append(status.Nodes, NodeSnapshot{
			Name:     cfg.Label(),
			Type:     cfg.Type,
			Endpoint: endpoint,
			Detour:   detour,
			TCP:      tcpSnap,
			UDP:      udpSnap,
		})
	}
	return status
}

func (p *probePool) TriggerProbe(ctx context.Context, wait bool) error {
	p.touched.Store(true)
	p.mu.Lock()
	if len(p.ordered) == 0 {
		p.mu.Unlock()
		return nil
	}
	targetRound := p.rounds + 1
	if p.probing {
		targetRound = p.rounds + 2
	}
	p.queueProbeLocked(probeReasonManual)
	if !wait {
		p.mu.Unlock()
		return nil
	}
	ch := p.roundDone
	p.mu.Unlock()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
		p.mu.RLock()
		done := len(p.ordered) == 0 || (p.rounds >= targetRound && !p.probing)
		ch = p.roundDone
		p.mu.RUnlock()
		if done {
			return nil
		}
	}
}
