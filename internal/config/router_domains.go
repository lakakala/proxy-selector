package config

import (
	"fmt"
	"strings"
	"time"

	"github.com/dlclark/regexp2"
	M "github.com/sagernet/sing/common/metadata"
	"gopkg.in/yaml.v3"

	"proxy-selector/internal/routing"
)

type domainMatchOptions struct {
	Domains []yaml.Node `yaml:"domains"`
}

func domainMatcher(options domainMatchOptions) (routing.Matcher, error) {
	domains, err := domainSet(options.Domains)
	if err != nil {
		return nil, err
	}
	return matchDomain(func(host string) bool { return domains[host] }), nil
}

func domainSuffixMatcher(options domainMatchOptions) (routing.Matcher, error) {
	suffixes, err := domainSet(options.Domains)
	if err != nil {
		return nil, err
	}
	return matchDomain(func(host string) bool {
		for {
			if suffixes[host] {
				return true
			}
			_, suffix, found := strings.Cut(host, ".")
			if !found {
				return false
			}
			host = suffix
		}
	}), nil
}

func domainSet(values []yaml.Node) (map[string]bool, error) {
	domains, err := matchStrings("domains", values)
	if err != nil {
		return nil, err
	}
	set := make(map[string]bool, len(domains))
	for _, domain := range domains {
		name := routing.NormalizeDomain(domain)
		if !M.IsDomainName(name) {
			return nil, fmt.Errorf("invalid domain name %q", domain)
		}
		set[name] = true
	}
	return set, nil
}

type domainKeywordOptions struct {
	Keywords []yaml.Node `yaml:"keywords"`
}

func domainKeywordMatcher(options domainKeywordOptions) (routing.Matcher, error) {
	keywords, err := matchStrings("keywords", options.Keywords)
	if err != nil {
		return nil, err
	}
	for i, keyword := range keywords {
		keywords[i] = strings.ToLower(keyword)
	}
	return matchDomain(func(host string) bool {
		for _, keyword := range keywords {
			if strings.Contains(host, keyword) {
				return true
			}
		}
		return false
	}), nil
}

type domainPatternOptions struct {
	Patterns []yaml.Node `yaml:"patterns"`
}

func domainWildcardMatcher(options domainPatternOptions) (routing.Matcher, error) {
	patterns, err := matchStrings("patterns", options.Patterns)
	if err != nil {
		return nil, err
	}
	for i, pattern := range patterns {
		patterns[i] = routing.NormalizeDomain(pattern)
	}
	return matchDomain(func(host string) bool {
		for _, pattern := range patterns {
			if matchWildcard(pattern, host) {
				return true
			}
		}
		return false
	}), nil
}

// A mismatch can extend the last star by one byte and retry its suffix.
func matchWildcard(pattern, host string) bool {
	patternIndex, hostIndex := 0, 0
	star, retry := -1, 0
	for hostIndex < len(host) {
		switch {
		case patternIndex < len(pattern) && pattern[patternIndex] == '*':
			star, retry = patternIndex, hostIndex
			patternIndex++
		case patternIndex < len(pattern) && (pattern[patternIndex] == '?' || pattern[patternIndex] == host[hostIndex]):
			patternIndex++
			hostIndex++
		case star >= 0:
			retry++
			patternIndex, hostIndex = star+1, retry
		default:
			return false
		}
	}
	return strings.TrimLeft(pattern[patternIndex:], "*") == ""
}

func domainRegexMatcher(options domainPatternOptions) (routing.Matcher, error) {
	patterns, err := matchStrings("patterns", options.Patterns)
	if err != nil {
		return nil, err
	}
	expressions := make([]*regexp2.Regexp, 0, len(patterns))
	for i, pattern := range patterns {
		expression, err := regexp2.Compile(pattern, regexp2.IgnoreCase)
		if err != nil {
			return nil, fmt.Errorf("invalid domain regex in patterns[%d]: %w", i, err)
		}
		expression.MatchTimeout = 100 * time.Millisecond
		expressions = append(expressions, expression)
	}
	return matchDomain(func(host string) bool {
		for _, expression := range expressions {
			if matched, err := expression.MatchString(host); err == nil && matched {
				return true
			}
		}
		return false
	}), nil
}

func matchDomain(match func(string) bool) routing.Matcher {
	return func(request routing.Request) bool {
		host := request.Domain()
		return host != "" && match(host)
	}
}

func matchStrings(field string, values []yaml.Node) ([]string, error) {
	if len(values) == 0 {
		return nil, fmt.Errorf("%s must be a non-empty list", field)
	}
	stringsToMatch := make([]string, 0, len(values))
	for i, node := range values {
		var value string
		if node.ShortTag() != "!!str" || node.Decode(&value) != nil || strings.TrimSpace(value) == "" {
			return nil, fmt.Errorf("%s[%d] must be a non-empty string", field, i)
		}
		stringsToMatch = append(stringsToMatch, value)
	}
	return stringsToMatch, nil
}
