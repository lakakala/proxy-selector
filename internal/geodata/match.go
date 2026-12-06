package geodata

import (
	"net/netip"
	"regexp"
	"slices"
	"strings"

	"go4.org/netipx"
)

// Snapshot is immutable. A route uses the same snapshot across all its rules.
type Snapshot struct {
	sites   map[string]siteMatcher
	ipSets  map[string]*netipx.IPSet
	country *countryDB
	asn     *asnDB
}

type siteMatcher struct {
	exact    map[string]bool
	suffixes map[string]bool
	keywords []string
	patterns []*regexp.Regexp
}

func (m siteMatcher) match(host string) bool {
	if m.exact[host] {
		return true
	}
	for suffix := host; suffix != ""; {
		if m.suffixes[suffix] {
			return true
		}
		_, suffix, _ = strings.Cut(suffix, ".")
	}
	for _, keyword := range m.keywords {
		if strings.Contains(host, keyword) {
			return true
		}
	}
	for _, pattern := range m.patterns {
		if pattern.MatchString(host) {
			return true
		}
	}
	return false
}

func (s *Snapshot) MatchSite(group, host string, inverse bool) bool {
	if s == nil || host == "" {
		return false
	}
	matcher, ok := s.sites[group]
	return ok && matcher.match(host) != inverse
}

func isLAN(ip netip.Addr) bool {
	return ip.IsPrivate() || ip.IsUnspecified() || ip.IsLoopback() || ip.IsMulticast() || ip.IsLinkLocalUnicast()
}

func (s *Snapshot) MatchGeoIP(codes []string, ip netip.Addr) bool {
	if !ip.IsValid() {
		return false
	}
	lan := isLAN(ip)
	for _, code := range codes {
		if code == "lan" && lan || code == "!lan" && !lan {
			return true
		}
	}
	if s == nil {
		return false
	}
	if s.country != nil {
		for _, code := range s.country.lookup(ip) {
			if code != "lan" && slices.Contains(codes, code) {
				return true
			}
		}
		return false
	}
	for _, code := range codes {
		name, inverse := strings.CutPrefix(code, "!")
		if name == "lan" {
			continue
		}
		if set := s.ipSets[name]; set != nil && set.Contains(ip) != inverse {
			return true
		}
	}
	return false
}

func (s *Snapshot) ASN(ip netip.Addr) uint32 {
	if s == nil || s.asn == nil || !ip.IsValid() {
		return 0
	}
	return s.asn.lookup(ip)
}
