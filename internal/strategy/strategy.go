// Package strategy owns upstream health checks and route selection.
package strategy

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gopkg.in/yaml.v3"

	"proxy-selector/internal/outbound"
	"proxy-selector/internal/speedtest"
)

type Protocol uint8

const (
	TCP Protocol = iota
	UDP
	protocolCount
)

func (p Protocol) String() string {
	if p == UDP {
		return "udp"
	}
	return "tcp"
}

type Request struct {
	Protocol   Protocol
	Host       string
	RequireTCP bool // a UDP path also needs a TCP control connection
	ReadOnly   bool // probes use the ordering without advancing selection state
}

type Candidate struct {
	Node   outbound.Node
	member *member
	health health
}

type Selection struct {
	Candidates []Candidate
	OnSuccess  func(Candidate)
	OnFailure  func(Candidate)
}

type Strategy interface {
	UpdateNodes([]outbound.Node)
	Run(context.Context, ...func())
	Select(Request) Selection
}

// A Stage applies one strategy to its pool or to the candidates from a prior stage.
type Stage interface {
	Strategy
	QueueProbe()
	selectFrom(Request, []Candidate) Selection
}

func configureThresholds(pool *probePool, maxLatency time.Duration, minBandwidth speedtest.Bandwidth, requireDownload bool) error {
	if maxLatency < 0 {
		return errors.New("selection.options.max_latency must be nonnegative")
	}
	if (minBandwidth > 0 || requireDownload) && (pool.compiled.probeType != ProbeTypeSpeedtest || !pool.compiled.downloadEnabled) {
		if requireDownload {
			return errors.New("highest_bandwidth strategy requires probe.type speedtest with download enabled")
		}
		return errors.New("selection.options.min_bandwidth requires probe.type speedtest with download enabled")
	}
	pool.maxLatency = maxLatency
	pool.minBandwidth = minBandwidth.BytesPerSec()
	return nil
}

type StickyOptions struct {
	Probe        ProbeOptions        `yaml:"probe"`
	TTL          time.Duration       `yaml:"ttl"`
	MaxLatency   time.Duration       `yaml:"max_latency"`
	MinBandwidth speedtest.Bandwidth `yaml:"min_bandwidth"`
}

type sticky struct {
	*probePool
	ttl time.Duration

	mu          sync.Mutex
	bindings    map[string]binding
	lastCleanup time.Time
}

type binding struct {
	member  *member
	expires time.Time
}

func NewSticky(options StickyOptions) (Stage, error) {
	if options.TTL <= 0 {
		return nil, errors.New("selection.options.ttl must be positive")
	}
	pool, err := newProbePool(options.Probe)
	if err != nil {
		return nil, err
	}
	if err := configureThresholds(pool, options.MaxLatency, options.MinBandwidth, false); err != nil {
		return nil, err
	}
	return &sticky{probePool: pool, ttl: options.TTL, bindings: make(map[string]binding)}, nil
}

func (s *sticky) Select(request Request) Selection {
	return s.selectFrom(request, nil)
}

func (s *sticky) selectFrom(request Request, previous []Candidate) Selection {
	if !request.ReadOnly {
		s.touch(time.Now())
	}
	candidates := s.candidates(request, previous)
	sortByLatency(candidates)
	if request.Host == "" || len(candidates) == 0 {
		return s.attachFeedback(request, Selection{Candidates: candidates})
	}

	host := strings.TrimSuffix(strings.ToLower(request.Host), ".")
	now := time.Now()
	s.mu.Lock()
	pinned := s.bindings[host]
	if !now.Before(pinned.expires) {
		if !request.ReadOnly {
			delete(s.bindings, host)
		}
		pinned = binding{}
	}
	s.mu.Unlock()
	for i, candidate := range candidates {
		if candidate.member == pinned.member {
			copy(candidates[1:i+1], candidates[:i])
			candidates[0] = candidate
			break
		}
	}
	if request.ReadOnly {
		return Selection{Candidates: candidates}
	}

	return s.attachFeedback(request, Selection{
		Candidates: candidates,
		OnSuccess: func(candidate Candidate) {
			if !s.isHealthy(candidate, request) {
				return
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			now := time.Now()
			if now.Sub(s.lastCleanup) >= s.ttl {
				for host, binding := range s.bindings {
					if !now.Before(binding.expires) {
						delete(s.bindings, host)
					}
				}
				s.lastCleanup = now
			}
			s.bindings[host] = binding{member: candidate.member, expires: now.Add(s.ttl)}
		},
	})
}

type LowestLatencyOptions struct {
	Probe        ProbeOptions        `yaml:"probe"`
	MaxLatency   time.Duration       `yaml:"max_latency"`
	MinBandwidth speedtest.Bandwidth `yaml:"min_bandwidth"`
	Tolerance    time.Duration       `yaml:"tolerance"`
}

type lowestLatency struct {
	*probePool
	tolerance time.Duration

	mu     sync.Mutex
	pinned [protocolCount]*member
}

func NewLowestLatency(options LowestLatencyOptions) (Stage, error) {
	if options.Tolerance < 0 {
		return nil, errors.New("selection.options.tolerance must be nonnegative")
	}
	pool, err := newProbePool(options.Probe)
	if err != nil {
		return nil, err
	}
	if err := configureThresholds(pool, options.MaxLatency, options.MinBandwidth, false); err != nil {
		return nil, err
	}
	return &lowestLatency{probePool: pool, tolerance: options.Tolerance}, nil
}

func (s *lowestLatency) Select(request Request) Selection {
	return s.selectFrom(request, nil)
}

func (s *lowestLatency) selectFrom(request Request, previous []Candidate) Selection {
	if !request.ReadOnly {
		s.touch(time.Now())
	}
	candidates := s.candidates(request, previous)
	sortByLatency(candidates)
	if s.tolerance > 0 {
		proto := s.effectiveProtocol(request.Protocol)
		if proto < protocolCount {
			s.mu.Lock()
			if len(candidates) == 0 {
				if !request.ReadOnly {
					s.pinned[proto] = nil
				}
			} else {
				pinned := s.pinned[proto]
				kept := false
				if pinned != nil {
					bestLatency := candidates[0].health.latency
					for i, candidate := range candidates {
						if candidate.member == pinned {
							if candidate.health.latency-bestLatency <= s.tolerance {
								copy(candidates[1:i+1], candidates[:i])
								candidates[0] = candidate
								kept = true
							}
							break
						}
					}
				}
				if !kept && !request.ReadOnly {
					s.pinned[proto] = candidates[0].member
				}
			}
			s.mu.Unlock()
		}
	}
	return s.attachFeedback(request, Selection{Candidates: candidates})
}

func sortByLatency(candidates []Candidate) {
	slices.SortStableFunc(candidates, func(a, b Candidate) int {
		return cmp.Compare(a.health.latency, b.health.latency)
	})
}

type HighestBandwidthOptions struct {
	Probe        ProbeOptions        `yaml:"probe"`
	MaxLatency   time.Duration       `yaml:"max_latency"`
	MinBandwidth speedtest.Bandwidth `yaml:"min_bandwidth"`
	Tolerance    speedtest.Bandwidth `yaml:"tolerance"`
}

type highestBandwidth struct {
	*probePool
	tolerance uint64

	mu     sync.Mutex
	pinned [protocolCount]*member
}

func NewHighestBandwidth(options HighestBandwidthOptions) (Stage, error) {
	pool, err := newProbePool(options.Probe)
	if err != nil {
		return nil, err
	}
	if err := configureThresholds(pool, options.MaxLatency, options.MinBandwidth, true); err != nil {
		return nil, err
	}
	return &highestBandwidth{probePool: pool, tolerance: options.Tolerance.BytesPerSec()}, nil
}

func (s *highestBandwidth) Select(request Request) Selection {
	return s.selectFrom(request, nil)
}

func (s *highestBandwidth) selectFrom(request Request, previous []Candidate) Selection {
	if !request.ReadOnly {
		s.touch(time.Now())
	}
	candidates := s.candidates(request, previous)
	sortByBandwidth(candidates)
	if s.tolerance > 0 {
		proto := s.effectiveProtocol(request.Protocol)
		if proto < protocolCount {
			s.mu.Lock()
			if len(candidates) == 0 {
				if !request.ReadOnly {
					s.pinned[proto] = nil
				}
			} else {
				pinned := s.pinned[proto]
				kept := false
				if pinned != nil {
					bestBW := candidates[0].health.metrics.DownloadBytesPerSec
					for i, candidate := range candidates {
						if candidate.member == pinned {
							pinnedBW := candidate.health.metrics.DownloadBytesPerSec
							if pinnedBW >= bestBW || bestBW-pinnedBW <= s.tolerance {
								copy(candidates[1:i+1], candidates[:i])
								candidates[0] = candidate
								kept = true
							}
							break
						}
					}
				}
				if !kept && !request.ReadOnly {
					s.pinned[proto] = candidates[0].member
				}
			}
			s.mu.Unlock()
		}
	}
	return s.attachFeedback(request, Selection{Candidates: candidates})
}

func sortByBandwidth(candidates []Candidate) {
	slices.SortStableFunc(candidates, func(a, b Candidate) int {
		if c := cmp.Compare(b.health.metrics.DownloadBytesPerSec, a.health.metrics.DownloadBytesPerSec); c != 0 {
			return c
		}
		return cmp.Compare(a.health.latency, b.health.latency)
	})
}

type RoundRobinOptions struct {
	Probe        ProbeOptions        `yaml:"probe"`
	BatchSize    batchSize           `yaml:"batch_size"`
	MaxLatency   time.Duration       `yaml:"max_latency"`
	MinBandwidth speedtest.Bandwidth `yaml:"min_bandwidth"`
}

type batchSize uint64

func (b *batchSize) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind != yaml.ScalarNode || value.Tag != "!!int" {
		return errors.New("selection.options.batch_size must be a positive integer")
	}
	var integer uint64
	if err := value.Decode(&integer); err != nil {
		return errors.New("selection.options.batch_size must be a positive integer")
	}
	*b = batchSize(integer)
	return nil
}

type roundRobin struct {
	*probePool
	batchSize uint64
	cursor    [protocolCount]atomic.Uint64
}

func NewRoundRobin(options RoundRobinOptions) (Stage, error) {
	if options.BatchSize == 0 {
		return nil, errors.New("selection.options.batch_size must be positive")
	}
	pool, err := newProbePool(options.Probe)
	if err != nil {
		return nil, err
	}
	if err := configureThresholds(pool, options.MaxLatency, options.MinBandwidth, false); err != nil {
		return nil, err
	}
	return &roundRobin{probePool: pool, batchSize: uint64(options.BatchSize)}, nil
}

func (s *roundRobin) Select(request Request) Selection {
	return s.selectFrom(request, nil)
}

func (s *roundRobin) selectFrom(request Request, previous []Candidate) Selection {
	if !request.ReadOnly {
		s.touch(time.Now())
	}
	candidates := s.candidates(request, previous)
	if len(candidates) == 0 {
		return Selection{}
	}
	cursor := &s.cursor[request.Protocol]
	requestNumber := cursor.Load()
	if !request.ReadOnly {
		requestNumber = cursor.Add(1) - 1
	}
	start := int(requestNumber / s.batchSize % uint64(len(candidates)))
	ordered := append(make([]Candidate, 0, len(candidates)), candidates[start:]...)
	return s.attachFeedback(request, Selection{Candidates: append(ordered, candidates[:start]...)})
}

type FailoverOptions struct {
	Probe         ProbeOptions        `yaml:"probe"`
	FailbackDelay time.Duration       `yaml:"failback_delay"`
	MaxLatency    time.Duration       `yaml:"max_latency"`
	MinBandwidth  speedtest.Bandwidth `yaml:"min_bandwidth"`
}

type failover struct {
	*probePool
	failbackDelay time.Duration
}

func NewFailover(options FailoverOptions) (Stage, error) {
	if options.FailbackDelay < 0 {
		return nil, errors.New("selection.options.failback_delay must be nonnegative")
	}
	pool, err := newProbePool(options.Probe)
	if err != nil {
		return nil, err
	}
	if err := configureThresholds(pool, options.MaxLatency, options.MinBandwidth, false); err != nil {
		return nil, err
	}
	return &failover{probePool: pool, failbackDelay: options.FailbackDelay}, nil
}

func (s *failover) Select(request Request) Selection {
	return s.selectFrom(request, nil)
}

func (s *failover) selectFrom(request Request, previous []Candidate) Selection {
	if !request.ReadOnly {
		s.touch(time.Now())
	}
	candidates := s.candidates(request, previous)
	if s.failbackDelay == 0 {
		return s.attachFeedback(request, Selection{Candidates: candidates})
	}
	cutoff := time.Now().Add(-s.failbackDelay)
	slices.SortStableFunc(candidates, func(a, b Candidate) int {
		aRecovering := a.health.recoveredAt.After(cutoff)
		bRecovering := b.health.recoveredAt.After(cutoff)
		switch {
		case aRecovering == bRecovering:
			return 0
		case aRecovering:
			return 1
		default:
			return -1
		}
	})
	return s.attachFeedback(request, Selection{Candidates: candidates})
}
