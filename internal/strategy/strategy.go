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
	Protocol Protocol
	Host     string
}

type Candidate struct {
	Node   outbound.Node
	member *member
	health health
}

type Selection struct {
	Candidates []Candidate
	OnSuccess  func(Candidate)
}

type Strategy interface {
	UpdateNodes([]outbound.Node)
	Run(context.Context)
	Select(Request) Selection
}

type StickyOptions struct {
	Probe ProbeOptions  `yaml:"probe"`
	TTL   time.Duration `yaml:"ttl"`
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

func NewSticky(options StickyOptions) (Strategy, error) {
	if options.TTL <= 0 {
		return nil, errors.New("selection.options.ttl must be positive")
	}
	pool, err := newProbePool(options.Probe)
	if err != nil {
		return nil, err
	}
	return &sticky{probePool: pool, ttl: options.TTL, bindings: make(map[string]binding)}, nil
}

func (s *sticky) Select(request Request) Selection {
	candidates := s.candidates(request.Protocol)
	sortByLatency(candidates)
	if request.Host == "" || len(candidates) == 0 {
		return Selection{Candidates: candidates}
	}

	host := strings.TrimSuffix(strings.ToLower(request.Host), ".")
	now := time.Now()
	s.mu.Lock()
	pinned := s.bindings[host]
	if !now.Before(pinned.expires) {
		delete(s.bindings, host)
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

	return Selection{
		Candidates: candidates,
		OnSuccess: func(candidate Candidate) {
			if !s.isHealthy(candidate, request.Protocol) {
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
	}
}

type LowestLatencyOptions struct {
	Probe      ProbeOptions  `yaml:"probe"`
	MaxLatency time.Duration `yaml:"max_latency"`
}

type lowestLatency struct {
	*probePool
	maxLatency time.Duration
}

func NewLowestLatency(options LowestLatencyOptions) (Strategy, error) {
	if options.MaxLatency < 0 {
		return nil, errors.New("selection.options.max_latency must be nonnegative")
	}
	pool, err := newProbePool(options.Probe)
	if err != nil {
		return nil, err
	}
	return &lowestLatency{probePool: pool, maxLatency: options.MaxLatency}, nil
}

func (s *lowestLatency) Select(request Request) Selection {
	candidates := s.candidates(request.Protocol)
	if s.maxLatency > 0 {
		candidates = slices.DeleteFunc(candidates, func(candidate Candidate) bool {
			return candidate.health.latency > s.maxLatency
		})
	}
	sortByLatency(candidates)
	return Selection{Candidates: candidates}
}

func sortByLatency(candidates []Candidate) {
	slices.SortStableFunc(candidates, func(a, b Candidate) int {
		return cmp.Compare(a.health.latency, b.health.latency)
	})
}

type RoundRobinOptions struct {
	Probe     ProbeOptions `yaml:"probe"`
	BatchSize batchSize    `yaml:"batch_size"`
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

func NewRoundRobin(options RoundRobinOptions) (Strategy, error) {
	if options.BatchSize == 0 {
		return nil, errors.New("selection.options.batch_size must be positive")
	}
	pool, err := newProbePool(options.Probe)
	if err != nil {
		return nil, err
	}
	return &roundRobin{probePool: pool, batchSize: uint64(options.BatchSize)}, nil
}

func (s *roundRobin) Select(request Request) Selection {
	candidates := s.candidates(request.Protocol)
	if len(candidates) == 0 {
		return Selection{}
	}
	requestNumber := s.cursor[request.Protocol].Add(1) - 1
	start := int(requestNumber / s.batchSize % uint64(len(candidates)))
	ordered := append(make([]Candidate, 0, len(candidates)), candidates[start:]...)
	return Selection{Candidates: append(ordered, candidates[:start]...)}
}

type FailoverOptions struct {
	Probe         ProbeOptions  `yaml:"probe"`
	FailbackDelay time.Duration `yaml:"failback_delay"`
}

type failover struct {
	*probePool
	failbackDelay time.Duration
}

func NewFailover(options FailoverOptions) (Strategy, error) {
	if options.FailbackDelay < 0 {
		return nil, errors.New("selection.options.failback_delay must be nonnegative")
	}
	pool, err := newProbePool(options.Probe)
	if err != nil {
		return nil, err
	}
	return &failover{probePool: pool, failbackDelay: options.FailbackDelay}, nil
}

func (s *failover) Select(request Request) Selection {
	candidates := s.candidates(request.Protocol)
	if s.failbackDelay == 0 {
		return Selection{Candidates: candidates}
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
	return Selection{Candidates: candidates}
}
