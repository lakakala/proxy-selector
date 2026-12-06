package config

import (
	"bytes"
	"errors"
	"fmt"
	"net/netip"
	"strings"

	"go4.org/netipx"
	"gopkg.in/yaml.v3"

	"proxy-selector/internal/geodata"
	"proxy-selector/internal/routing"
)

func init() {
	mustRegisterRouter("cidr", cidrMatcher)
	mustRegisterRouter("ip_suffix", ipSuffixMatcher)
	mustRegisterGeoRouter("geosite", geositeMatcher)
	mustRegisterGeoRouter("geoip", geoipMatcher)
	mustRegisterGeoRouter("ip_asn", asnMatcher)
}

func mustRegisterGeoRouter[Options any](name string, build func(Options) (routing.Matcher, geodata.Requirements, error)) {
	if err := registerRouter(name, false, build); err != nil {
		panic(err)
	}
}

type cidrMatchOptions struct {
	CIDRs     []yaml.Node `yaml:"cidrs"`
	NoResolve bool        `yaml:"no_resolve"`
}

func cidrMatcher(options cidrMatchOptions) (routing.Matcher, error) {
	cidrs, err := matchStrings("cidrs", options.CIDRs)
	if err != nil {
		return nil, err
	}
	var builder netipx.IPSetBuilder
	for _, cidr := range cidrs {
		prefix, err := netip.ParsePrefix(cidr)
		if err != nil {
			return nil, fmt.Errorf("invalid CIDR %q: %w", cidr, err)
		}
		if prefix.Addr().Is4In6() && prefix.Bits() >= 96 {
			prefix = netip.PrefixFrom(prefix.Addr().Unmap(), prefix.Bits()-96)
		}
		builder.AddPrefix(prefix.Masked())
	}
	set, err := builder.IPSet()
	if err != nil {
		return nil, err
	}
	return func(request routing.Request) bool {
		return set.Contains(request.TargetIP(options.NoResolve))
	}, nil
}

type ipSuffixOptions struct {
	Suffixes  []yaml.Node `yaml:"suffixes"`
	NoResolve bool        `yaml:"no_resolve"`
}

type ipSuffix struct {
	address []byte
	first   int
	mask    byte
}

func ipSuffixMatcher(options ipSuffixOptions) (routing.Matcher, error) {
	values, err := matchStrings("suffixes", options.Suffixes)
	if err != nil {
		return nil, err
	}
	patterns := make([]ipSuffix, 0, len(values))
	for _, value := range values {
		suffix, err := netip.ParsePrefix(value)
		if err != nil {
			return nil, fmt.Errorf("invalid IP suffix %q: %w", value, err)
		}
		if suffix.Addr().Is4In6() {
			if suffix.Bits() > 32 {
				return nil, fmt.Errorf("invalid IP suffix %q: IPv4-mapped IPv6 suffix length must be at most 32", value)
			}
			suffix = netip.PrefixFrom(suffix.Addr().Unmap(), suffix.Bits())
		}
		address := suffix.Addr().AsSlice()
		patterns = append(patterns, ipSuffix{
			address: address,
			first:   len(address) - suffix.Bits()/8,
			mask:    byte(1<<(suffix.Bits()%8) - 1),
		})
	}
	return func(request routing.Request) bool {
		address := request.TargetIP(options.NoResolve).AsSlice()
		for _, suffix := range patterns {
			if len(address) != len(suffix.address) || !bytes.Equal(address[suffix.first:], suffix.address[suffix.first:]) {
				continue
			}
			if suffix.mask == 0 || address[suffix.first-1]&suffix.mask == suffix.address[suffix.first-1]&suffix.mask {
				return true
			}
		}
		return false
	}, nil
}

type geositeMatchOptions struct {
	Groups []yaml.Node `yaml:"groups"`
}

func geositeMatcher(options geositeMatchOptions) (routing.Matcher, geodata.Requirements, error) {
	values, err := matchStrings("groups", options.Groups)
	if err != nil {
		return nil, geodata.Requirements{}, err
	}
	type selector struct {
		group   string
		inverse bool
	}
	selectors := make([]selector, 0, len(values))
	var required geodata.Requirements
	for _, value := range values {
		group, inverse := strings.CutPrefix(strings.ToLower(strings.TrimSpace(value)), "!")
		parts := strings.Split(group, "@")
		name := strings.TrimSpace(parts[0])
		if name == "" || strings.HasPrefix(name, "!") {
			return nil, geodata.Requirements{}, fmt.Errorf("invalid geosite group %q", value)
		}
		attributes := []string{name}
		for _, attr := range parts[1:] {
			if attr = strings.TrimSpace(attr); attr != "" {
				attributes = append(attributes, attr)
			}
		}
		key := strings.Join(attributes, "@")
		selectors = append(selectors, selector{key, inverse})
		required.SiteGroups = append(required.SiteGroups, key)
	}
	return func(request routing.Request) bool {
		host := request.Domain()
		for _, selected := range selectors {
			if request.Geodata.MatchSite(selected.group, host, selected.inverse) {
				return true
			}
		}
		return false
	}, required, nil
}

type geoipMatchOptions struct {
	Codes     []yaml.Node `yaml:"codes"`
	NoResolve bool        `yaml:"no_resolve"`
}

func geoipMatcher(options geoipMatchOptions) (routing.Matcher, geodata.Requirements, error) {
	codes, err := matchStrings("codes", options.Codes)
	if err != nil {
		return nil, geodata.Requirements{}, err
	}
	var required geodata.Requirements
	for i, value := range codes {
		code := strings.ToLower(strings.TrimSpace(value))
		name := strings.TrimPrefix(code, "!")
		if name == "" || strings.HasPrefix(name, "!") {
			return nil, geodata.Requirements{}, fmt.Errorf("invalid geoip code %q", value)
		}
		codes[i] = code
		if name != "lan" {
			required.IPCodes = append(required.IPCodes, code)
		}
	}
	return func(request routing.Request) bool {
		return request.Geodata.MatchGeoIP(codes, request.TargetIP(options.NoResolve))
	}, required, nil
}

type asnMatchOptions struct {
	ASNs      []yaml.Node `yaml:"asns"`
	NoResolve bool        `yaml:"no_resolve"`
}

func asnMatcher(options asnMatchOptions) (routing.Matcher, geodata.Requirements, error) {
	if len(options.ASNs) == 0 {
		return nil, geodata.Requirements{}, errors.New("asns must be a non-empty list")
	}
	numbers := make(map[uint32]bool, len(options.ASNs))
	for i, value := range options.ASNs {
		var number uint32
		if value.ShortTag() != "!!int" || value.Decode(&number) != nil || number == 0 {
			return nil, geodata.Requirements{}, fmt.Errorf("asns[%d] must be an integer from 1 to 4294967295", i)
		}
		numbers[number] = true
	}
	return func(request routing.Request) bool {
		return numbers[request.Geodata.ASN(request.TargetIP(options.NoResolve))]
	}, geodata.Requirements{ASN: true}, nil
}
