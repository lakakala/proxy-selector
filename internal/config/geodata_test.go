package config

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/routing"
)

func TestIPSuffixMatchesLowBits(t *testing.T) {
	for _, tt := range []struct {
		options string
		matches []string
		misses  []string
	}{
		{
			"{suffixes: ['192.0.2.43/13'], no_resolve: true}",
			[]string{"203.50.34.43", "::ffff:203.50.34.43"},
			[]string{"203.50.35.43", "203.50.34.42", "2001:db8::222b"},
		},
		{
			"{suffixes: ['::ffff:192.0.2.43/13'], no_resolve: true}",
			[]string{"203.50.34.43", "::ffff:203.50.34.43"},
			[]string{"203.50.35.43", "2001:db8::22b", "2001:db8::222b"},
		},
		{
			"{suffixes: ['2001:db8::12ab/11'], no_resolve: true}",
			[]string{"fd00::9aab", "2001:db8::12ab"},
			[]string{"fd00::9bab", "fd00::9aaf", "192.0.18.171"},
		},
		{
			"{suffixes: ['192.0.2.43/0'], no_resolve: true}",
			[]string{"203.0.113.5"},
			[]string{"2001:db8::5", "example.test"},
		},
		{
			"{suffixes: ['192.0.2.43/32', '2001:db8::5/128'], no_resolve: true}",
			[]string{"192.0.2.43", "2001:db8::5"},
			[]string{"192.0.2.44", "fd00::5"},
		},
	} {
		t.Run(tt.options, func(t *testing.T) {
			rules, err := loadTestRouter("ip_suffix", tt.options)
			if err != nil {
				t.Fatal(err)
			}
			for _, host := range tt.matches {
				if _, ok := rules.Resolve(routing.Request{Destination: M.ParseSocksaddrHostPort(host, 443)}); !ok {
					t.Errorf("want %s to match", host)
				}
			}
			for _, host := range tt.misses {
				if _, ok := rules.Resolve(routing.Request{Destination: M.ParseSocksaddrHostPort(host, 443)}); ok {
					t.Errorf("unexpected match for %s", host)
				}
			}
		})
	}
}

func TestCIDRMatchesMappedAndIPv6Addresses(t *testing.T) {
	rules, err := loadTestRouter("cidr", "{cidrs: ['::ffff:192.0.2.0/120', '2001:db8::/32']}")
	if err != nil {
		t.Fatal(err)
	}
	for _, ip := range []string{"192.0.2.1", "::ffff:192.0.2.2", "2001:db8::1%eth0"} {
		if _, ok := rules.Resolve(routing.Request{Destination: M.ParseSocksaddrHostPort(ip, 443)}); !ok {
			t.Errorf("want %s to match", ip)
		}
	}
}

type ipLookup func(context.Context, string, string) ([]netip.Addr, error)

func (f ipLookup) LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error) {
	return f(ctx, network, host)
}

func TestIPRulesShareDNSAcrossConditionsAndRules(t *testing.T) {
	cfg, err := parseTestConfig([]byte(`
outputs:
  - {key: early, type: blackhole}
  - {key: combined, type: blackhole}
  - {key: ipv6, type: blackhole}
  - {key: resolved, type: direct}
  - {key: fallback, type: direct}
input_groups:
  - inputs: [{type: http}]
    routers:
      - {type: cidr, options: {cidrs: ['203.0.113.0/24'], no_resolve: true}, output_key: early}
      - type: and
        options:
          conditions:
            - {type: cidr, options: {cidrs: ['203.0.113.0/24']}}
            - {type: ip_suffix, options: {suffixes: ['192.0.2.8/8'], no_resolve: true}}
        output_key: combined
      - {type: cidr, options: {cidrs: ['2001:db8::/32']}, output_key: ipv6}
      - {type: ip_suffix, options: {suffixes: ['192.0.2.7/8'], no_resolve: true}, output_key: resolved}
      - {type: domain, options: {domains: [via-dns.test]}, output_key: fallback}
`))
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name string
		ips  []netip.Addr
		err  error
		want string
	}{
		{"IPv4 preferred", []netip.Addr{netip.MustParseAddr("2001:db8::7"), netip.MustParseAddr("203.0.113.7")}, nil, "resolved"},
		{"later condition reuses IP", []netip.Addr{netip.MustParseAddr("203.0.113.8")}, nil, "combined"},
		{"IPv6 fallback", []netip.Addr{netip.MustParseAddr("2001:db8::7")}, nil, "ipv6"},
		{"failure memoized", nil, errors.New("no DNS answer"), "fallback"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			resolver := ipLookup(func(ctx context.Context, network, host string) ([]netip.Addr, error) {
				calls++
				if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 5*time.Second {
					t.Errorf("unexpected DNS deadline %v", deadline)
				}
				if host != "VIA-DNS.test." || network != "ip" {
					t.Errorf("unexpected lookup %s %s", network, host)
				}
				return tt.ips, tt.err
			})
			request := routing.Request{Context: t.Context(), Destination: M.ParseSocksaddr("VIA-DNS.test.:443"), Resolver: resolver}
			index, ok := cfg.InputGroups[0].Routers.Resolve(request)
			if !ok || cfg.Outputs[index].Key != tt.want || calls != 1 {
				t.Fatalf("matching = %v, output = %d, DNS calls = %d, want output %s after one call", ok, index, calls, tt.want)
			}
		})
	}
}

func TestNoResolveSkipsLookup(t *testing.T) {
	rules, err := loadTestRouter("geoip", "{codes: [LAN], no_resolve: true}")
	if err != nil {
		t.Fatal(err)
	}
	request := routing.Request{
		Context:     t.Context(),
		Destination: M.ParseSocksaddr("localhost:443"),
		Resolver: ipLookup(func(context.Context, string, string) ([]netip.Addr, error) {
			t.Fatal("no_resolve performed a lookup")
			return nil, nil
		}),
	}
	if _, ok := rules.Resolve(request); ok {
		t.Fatal("domain without an IP matched geoip lan")
	}
	for _, ip := range []string{"127.0.0.1", "::ffff:10.0.0.1", "fe80::3", "ff02::1", "::"} {
		request.Destination = M.ParseSocksaddrHostPort(ip, 443)
		if _, ok := rules.Resolve(request); !ok {
			t.Errorf("want %s to match geoip lan", ip)
		}
	}
	request.Destination = M.ParseSocksaddr("203.0.113.1:443")
	if _, ok := rules.Resolve(request); ok {
		t.Fatal("public address matched geoip lan")
	}

	inverseRules, err := loadTestRouter("geoip", "{codes: ['!LAN'], no_resolve: true}")
	if err != nil {
		t.Fatal(err)
	}
	request.Destination = M.ParseSocksaddr("localhost:443")
	if _, ok := inverseRules.Resolve(request); ok {
		t.Fatal("domain without an IP matched geoip !lan")
	}
	for _, ip := range []string{"127.0.0.1", "::ffff:10.0.0.1", "fe80::3", "ff02::1", "::"} {
		request.Destination = M.ParseSocksaddrHostPort(ip, 443)
		if _, ok := inverseRules.Resolve(request); ok {
			t.Errorf("LAN address %s matched geoip !lan", ip)
		}
	}
	for _, ip := range []string{"203.0.113.1", "2001:db8::1"} {
		request.Destination = M.ParseSocksaddrHostPort(ip, 443)
		if _, ok := inverseRules.Resolve(request); !ok {
			t.Errorf("public address %s did not match geoip !lan", ip)
		}
	}
}

func TestGeodataConfigResolvesPathsAndCollectsConditionRequirements(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(`
data: ./cache/data
geodata:
  geosite: https://example.test/geosite.dat
  geoip: https://example.test/ip-data?version=1
  asn: https://example.test/asn.mmdb
outputs: [{key: local, type: direct}]
input_groups:
  - inputs: [{type: http}]
    routers:
      - type: or
        options:
          conditions:
            - {type: geosite, options: {groups: ['!Microsoft@CN@Ads']}}
            - {type: geoip, options: {codes: [LAN, CN, '!JP']}}
            - {type: ip_asn, options: {asns: [13335]}}
        output_key: local
`), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(filepath.Dir(path), "cache", "data"); cfg.DataDir != want {
		t.Errorf("data path = %q, want %q", cfg.DataDir, want)
	}
	geo := cfg.Geodata
	if geo.GeoSite != "https://example.test/geosite.dat" || geo.GeoIP != "https://example.test/ip-data?version=1" ||
		geo.ASN != "https://example.test/asn.mmdb" || geo.Refresh != 24*time.Hour {
		t.Errorf("unexpected Geo data settings %+v", geo)
	}
	req := cfg.GeoRequirements
	if !slices.Equal(req.SiteGroups, []string{"microsoft@cn@ads"}) || !slices.Equal(req.IPCodes, []string{"cn", "!jp"}) || !req.ASN {
		t.Fatalf("unexpected requirements %+v", req)
	}
}

func TestGeodataConfigRejectsInvalidSources(t *testing.T) {
	for _, tt := range []struct{ geodata, want string }{
		{"geodata: {geosite: {path: old.dat, url: https://example.test/sites}}", "geodata.geosite"},
		{"geodata: {geoip: null}", "geodata.geoip"},
		{"geodata: {geoip: ''}", "geodata.geoip"},
		{"geodata: {geoip: file:///tmp/geoip.dat}", "geodata.geoip"},
		{"geodata: {asn: https:///asn}", "geodata.asn"},
		{"geodata: {missing: https://example.test/data}", "field missing"},
		{"geodata_refresh: -1s", "geodata_refresh must be nonnegative"},
	} {
		t.Run(tt.geodata, func(t *testing.T) {
			_, err := parseTestConfig([]byte("outputs: [{type: direct}]\n" + tt.geodata))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want %q", err, tt.want)
			}
		})
	}
	for _, want := range []time.Duration{0, 30 * time.Minute} {
		cfg, err := parseTestConfig(fmt.Appendf(nil, "outputs: [{type: direct}]\ngeodata_refresh: %s\n", want))
		if err != nil || cfg.Geodata.Refresh != want {
			t.Fatalf("geodata_refresh = %v, %v, want %v", cfg.Geodata.Refresh, err, want)
		}
	}
}

func TestGeodataOutputKeyValidation(t *testing.T) {
	cfg, err := parseTestConfig([]byte(`
geodata:
  geosite: https://example.test/geosite.dat
  output_key: combined
outputs:
  - {key: local, type: direct}
  - {key: proxy, type: socks5, options: {server: '127.0.0.1:1081'}}
  - {key: combined, type: virtual, options: {output_key: [proxy, local]}}
input_groups:
  - inputs: [{type: http}]
    routers: [{type: all, output_key: local}]
`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.GeoOutputIndex == nil || *cfg.GeoOutputIndex != 2 {
		t.Fatalf("GeoOutputIndex = %v, want 2", cfg.GeoOutputIndex)
	}

	omitted, err := parseTestConfig([]byte("outputs: [{key: local, type: direct}]\n"))
	if err != nil {
		t.Fatal(err)
	}
	if omitted.GeoOutputIndex != nil {
		t.Fatalf("omitted GeoOutputIndex = %v, want nil", omitted.GeoOutputIndex)
	}

	const outputs = "outputs:\n  - {key: local, type: direct}\n  - {key: drop, type: blackhole}\n"
	for _, tt := range []struct{ key, want string }{
		{"''", "geodata.output_key must specify one non-empty output key"},
		{"'   '", "geodata.output_key must specify one non-empty output key"},
		{"null", "geodata.output_key must specify one non-empty output key"},
		{"123", "geodata.output_key must specify one non-empty output key"},
		{"[local]", "geodata.output_key must specify one non-empty output key"},
		{"missing", "geodata.output_key references unknown output \"missing\""},
		{"drop", "geodata.output_key references blackhole output \"drop\""},
	} {
		t.Run(tt.key, func(t *testing.T) {
			_, err := parseTestConfig([]byte(outputs + "geodata: {output_key: " + tt.key + "}\n"))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestRejectInvalidGeodataRules(t *testing.T) {
	for _, tt := range []struct{ kind, options, want string }{
		{"ip_suffix", "{suffixes: ['192.0.2.0/33']}", "invalid IP suffix"},
		{"ip_suffix", "{suffixes: ['::ffff:192.0.2.43/33']}", "IPv4-mapped IPv6"},
		{"geosite", "{groups: ['@cn']}", "invalid geosite group"},
		{"geosite", "{groups: [cn]}", "require geodata.geosite"},
		{"or", "{conditions: [{type: all}, {type: geosite, options: {groups: [cn]}}]}", "require geodata.geosite"},
		{"geoip", "{codes: ['!']}", "invalid geoip code"},
		{"geoip", "{codes: [CN]}", "require geodata.geoip"},
		{"ip_asn", "{asns: [0]}", "must be an integer"},
		{"ip_asn", "{asns: ['13335']}", "must be an integer"},
		{"ip_asn", "{asns: [13335]}", "require geodata.asn"},
	} {
		t.Run(tt.kind+" "+tt.options, func(t *testing.T) {
			_, err := loadTestRouter(tt.kind, tt.options)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want %q", err, tt.want)
			}
		})
	}
}
