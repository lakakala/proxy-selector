// Package routing matches requests against ordered rules and resolves an output.
package routing

import (
	"context"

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
	Match       Matcher
	OutputIndex int
}

type Rules []Rule

func (rules Rules) Resolve(request Request) (int, bool) {
	request.ip = &ipResolution{address: literalIP(request.Destination)}
	for _, rule := range rules {
		if rule.Match(request) {
			return rule.OutputIndex, true
		}
	}
	return 0, false
}

func (rules Rules) OutputIndices() []int {
	var indices []int
	for _, rule := range rules {
		indices = append(indices, rule.OutputIndex)
	}
	return indices
}
