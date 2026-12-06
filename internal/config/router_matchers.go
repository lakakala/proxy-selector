package config

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"

	"proxy-selector/internal/routing"
	"proxy-selector/internal/strategy"
)

func init() {
	mustRegisterRouter("protocol", protocolMatcher)
	mustRegisterRouter("domain", domainMatcher)
	mustRegisterRouter("domain_suffix", domainSuffixMatcher)
	mustRegisterRouter("domain_keyword", domainKeywordMatcher)
	mustRegisterRouter("domain_wildcard", domainWildcardMatcher)
	mustRegisterRouter("domain_regex", domainRegexMatcher)
	mustRegisterRouter("port", portMatcher)
	mustRegisterRouter("all", func(struct{}) (routing.Matcher, error) { return matchAll, nil })
}

func mustRegisterRouter[Options any](name string, build func(Options) (routing.Matcher, error)) {
	if err := RegisterRouter(name, build); err != nil {
		panic(err)
	}
}

func matchAll(routing.Request) bool { return true }

type protocolMatchOptions struct {
	Protocols []*string `yaml:"protocols"`
}

func protocolMatcher(options protocolMatchOptions) (routing.Matcher, error) {
	if len(options.Protocols) == 0 {
		return nil, errors.New("protocols must be a non-empty list")
	}
	var protocols []strategy.Protocol
	for _, value := range options.Protocols {
		if value == nil {
			return nil, errors.New("protocols must contain tcp or udp")
		}
		switch *value {
		case "tcp":
			protocols = append(protocols, strategy.TCP)
		case "udp":
			protocols = append(protocols, strategy.UDP)
		default:
			return nil, fmt.Errorf("unknown protocol %q, want tcp or udp", *value)
		}
	}
	return func(request routing.Request) bool { return slices.Contains(protocols, request.Protocol) }, nil
}

type portMatchOptions struct {
	Ports yaml.Node `yaml:"ports"`
}

type portRange struct {
	first uint16
	last  uint16
}

func portMatcher(options portMatchOptions) (routing.Matcher, error) {
	var expression string
	if options.Ports.ShortTag() != "!!str" || options.Ports.Decode(&expression) != nil {
		return nil, errors.New("ports must be a string expression")
	}
	parts := strings.Split(strings.ReplaceAll(expression, ",", "/"), "/")
	ranges := make([]portRange, 0, len(parts))
	for _, part := range parts {
		first, last, isRange := strings.Cut(part, "-")
		if !isRange {
			last = first
		}
		start, startErr := strconv.ParseUint(strings.TrimSpace(first), 10, 16)
		end, endErr := strconv.ParseUint(strings.TrimSpace(last), 10, 16)
		if startErr != nil || endErr != nil || start == 0 || end == 0 {
			return nil, fmt.Errorf("invalid port expression segment %q: expected ports from 1 to 65535", part)
		}
		ranges = append(ranges, portRange{first: uint16(min(start, end)), last: uint16(max(start, end))})
	}
	slices.SortFunc(ranges, func(a, b portRange) int { return cmp.Compare(a.first, b.first) })
	merged := ranges[:0]
	for _, span := range ranges {
		previous := len(merged) - 1
		if previous >= 0 && int(span.first) <= int(merged[previous].last)+1 {
			merged[previous].last = max(merged[previous].last, span.last)
		} else {
			merged = append(merged, span)
		}
	}
	return func(request routing.Request) bool {
		port := request.Destination.Port
		index := sort.Search(len(merged), func(i int) bool { return merged[i].last >= port })
		return index < len(merged) && merged[index].first <= port
	}, nil
}
