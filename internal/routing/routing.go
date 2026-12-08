// Package routing matches requests against ordered rules and resolves an output.
package routing

import (
	"context"
	"net/netip"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/geodata"
	"proxy-selector/internal/strategy"
)

type Request struct {
	Protocol    strategy.Protocol
	Destination M.Socksaddr
	Context     context.Context
	Resolver    IPResolver
	Geodata     *geodata.Snapshot

	ip *ipResolution
}

// Matcher reports whether a rule applies to a request. It may be called concurrently.
type Matcher func(Request) bool

type Rule struct {
	Type        string
	Match       Matcher
	OutputIndex int
}

type Rules []Rule

// MatchResult describes the rule that matched a request and any IP resolved during matching.
type MatchResult struct {
	RuleIndex   int
	RuleType    string
	OutputIndex int
	ResolvedIP  netip.Addr
}

func (rules Rules) ResolveMatch(request Request) (MatchResult, bool) {
	resolution := &ipResolution{address: LiteralIP(request.Destination)}
	request.ip = resolution
	for i, rule := range rules {
		if rule.Match(request) {
			var resolvedIP netip.Addr
			if resolution.attempted && resolution.address.IsValid() {
				resolvedIP = resolution.address
			}
			return MatchResult{
				RuleIndex:   i,
				RuleType:    rule.Type,
				OutputIndex: rule.OutputIndex,
				ResolvedIP:  resolvedIP,
			}, true
		}
	}
	return MatchResult{}, false
}

func (rules Rules) Resolve(request Request) (int, bool) {
	match, ok := rules.ResolveMatch(request)
	return match.OutputIndex, ok
}

func (rules Rules) OutputIndices() []int {
	var indices []int
	for _, rule := range rules {
		indices = append(indices, rule.OutputIndex)
	}
	return indices
}
