package geodata

import (
	"errors"
	"fmt"
	"net/netip"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"go4.org/netipx"
	"google.golang.org/protobuf/encoding/protowire"
)

type field struct {
	number protowire.Number
	kind   protowire.Type
	bytes  []byte
	value  uint64
}

// walkFields reads the DAT wire format without needing generated message types.
func walkFields(data []byte, visit func(field) error) error {
	for len(data) > 0 {
		number, kind, n := protowire.ConsumeTag(data)
		if n < 0 {
			return protowire.ParseError(n)
		}
		data = data[n:]
		f := field{number: number, kind: kind}
		switch kind {
		case protowire.BytesType:
			f.bytes, n = protowire.ConsumeBytes(data)
		case protowire.VarintType:
			f.value, n = protowire.ConsumeVarint(data)
		default:
			n = protowire.ConsumeFieldValue(number, kind, data)
		}
		if n < 0 {
			return protowire.ParseError(n)
		}
		if err := visit(f); err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}

func (f field) text() (string, error) {
	if f.kind != protowire.BytesType || !utf8.Valid(f.bytes) {
		return "", fmt.Errorf("invalid text in DAT field %d", f.number)
	}
	return string(f.bytes), nil
}

// GeoIPList and GeoSiteList both store named sets as repeated field 1.
// Each set uses field 1 for the name and field 2 for its records.
func namedEntries(data []byte, required map[string]bool) (map[string][][]byte, error) {
	sets := make(map[string][][]byte, len(required))
	err := walkFields(data, func(entry field) error {
		if entry.number != 1 {
			return nil
		}
		if entry.kind != protowire.BytesType {
			return errors.New("invalid DAT entry")
		}
		var name string
		err := walkFields(entry.bytes, func(f field) error {
			switch f.number {
			case 1:
				var err error
				name, err = f.text()
				return err
			case 2:
				if f.kind != protowire.BytesType {
					return errors.New("invalid DAT set record")
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		name = strings.ToLower(name)
		if name == "" {
			return errors.New("DAT entry is missing a name")
		}
		if required[name] {
			sets[name] = append(sets[name], entry.bytes)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for name := range required {
		if _, ok := sets[name]; !ok {
			return nil, fmt.Errorf("DAT set %q is missing", name)
		}
	}
	return sets, nil
}

func walkRecords(entries [][]byte, visit func([]byte) error) error {
	for _, entry := range entries {
		if err := walkFields(entry, func(f field) error {
			if f.number == 2 {
				return visit(f.bytes)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

func compileSites(data []byte, groups []string) (map[string]siteMatcher, error) {
	required := make(map[string]bool)
	for _, group := range groups {
		name, _, _ := strings.Cut(group, "@")
		required[name] = true
	}
	entries, err := namedEntries(data, required)
	if err != nil {
		return nil, err
	}
	matchers := make(map[string]siteMatcher)
	for _, group := range groups {
		if _, ok := matchers[group]; ok {
			continue
		}
		parts := strings.Split(group, "@")
		matcher := siteMatcher{exact: make(map[string]bool), suffixes: make(map[string]bool)}
		err := walkRecords(entries[parts[0]], func(data []byte) error {
			return matcher.addRecord(data, parts[1:])
		})
		if err != nil {
			return nil, fmt.Errorf("geosite group %q: %w", group, err)
		}
		matchers[group] = matcher
	}
	return matchers, nil
}

func (m *siteMatcher) addRecord(data []byte, required []string) error {
	var kind uint64 // Plain is the default enum value.
	var value string
	var attributes []string
	err := walkFields(data, func(f field) error {
		switch f.number {
		case 1:
			if f.kind != protowire.VarintType || f.value > 3 {
				return errors.New("invalid GeoSite domain type")
			}
			kind = f.value
		case 2:
			var err error
			value, err = f.text()
			return err
		case 3:
			if f.kind != protowire.BytesType {
				return errors.New("invalid GeoSite attribute")
			}
			if len(required) == 0 {
				return nil
			}
			return walkFields(f.bytes, func(key field) error {
				if key.number != 1 {
					return nil
				}
				name, err := key.text()
				attributes = append(attributes, strings.ToLower(name))
				return err
			})
		}
		return nil
	})
	if err != nil {
		return err
	}
	if value == "" {
		return errors.New("GeoSite record has no value")
	}
	for _, name := range required {
		if !slices.Contains(attributes, name) {
			return nil
		}
	}
	switch kind {
	case 0: // Plain
		m.keywords = append(m.keywords, strings.ToLower(value))
	case 1: // Regex
		pattern, err := regexp.Compile(value)
		if err != nil {
			return err
		}
		m.patterns = append(m.patterns, pattern)
	case 2: // Domain
		m.suffixes[strings.ToLower(strings.TrimSuffix(value, "."))] = true
	case 3: // Full
		m.exact[strings.ToLower(strings.TrimSuffix(value, "."))] = true
	}
	return nil
}

func compileIPSets(data []byte, codes []string) (map[string]*netipx.IPSet, error) {
	required := make(map[string]bool)
	for _, code := range codes {
		required[strings.TrimPrefix(code, "!")] = true
	}
	entries, err := namedEntries(data, required)
	if err != nil {
		return nil, err
	}
	sets := make(map[string]*netipx.IPSet)
	for name, records := range entries {
		var builder netipx.IPSetBuilder
		err := walkRecords(records, func(data []byte) error {
			prefix, err := readCIDR(data)
			if err != nil {
				return err
			}
			builder.AddPrefix(prefix)
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("geoip code %q: %w", name, err)
		}
		set, err := builder.IPSet()
		if err != nil {
			return nil, err
		}
		sets[name] = set
	}
	return sets, nil
}

func readCIDR(data []byte) (netip.Prefix, error) {
	var addr netip.Addr
	var bits uint64
	err := walkFields(data, func(f field) error {
		switch f.number {
		case 1:
			var ok bool
			if addr, ok = netip.AddrFromSlice(f.bytes); f.kind != protowire.BytesType || !ok {
				return errors.New("invalid GeoIP address")
			}
		case 2:
			if f.kind != protowire.VarintType {
				return errors.New("invalid GeoIP prefix length")
			}
			bits = f.value
		}
		return nil
	})
	if err != nil {
		return netip.Prefix{}, err
	}
	if !addr.IsValid() || bits > uint64(addr.BitLen()) {
		return netip.Prefix{}, errors.New("invalid GeoIP CIDR")
	}
	if addr.Is4In6() && bits >= 96 {
		addr, bits = addr.Unmap(), bits-96
	}
	return netip.PrefixFrom(addr, int(bits)).Masked(), nil
}
