package config

import (
	"fmt"
	"strings"
	"testing"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/routing"
)

func TestDomainRouterTypes(t *testing.T) {
	for _, tt := range []struct {
		kind    string
		options string
		matches []string
		misses  []string
	}{
		{
			kind:    "domain",
			options: `{domains: ['Example.com.', 'example.net']}`,
			matches: []string{"EXAMPLE.COM.", "example.net"},
			misses:  []string{"sub.example.com", "notexample.com"},
		},
		{
			kind:    "domain_suffix",
			options: `{domains: ['Example.com.', 'example.net']}`,
			matches: []string{"EXAMPLE.COM.", "deep.Sub.Example.COM.", "sub.example.net"},
			misses:  []string{"notexample.com", "example.com.test"},
		},
		{
			kind:    "domain_keyword",
			options: `{keywords: ['Asset', '.mirror']}`,
			matches: []string{"cdn-MYASSET.example.com", "api.MIRROR.example.com."},
			misses:  []string{"cdn.example.com", "mirror.example.com"},
		},
		{
			kind:    "domain_wildcard",
			options: `{patterns: ['API*.Example.com.', 'node?.test', 'literal.test']}`,
			matches: []string{"api.example.com", "API-east.edge.example.com.", "node7.test", "literal.test"},
			misses:  []string{"other-api-one.example.com", "api-east.example.net", "node.test", "node12.test", "nodeé.test", "literalXtest"},
		},
		{
			kind:    "domain_regex",
			options: `{patterns: ['(?<=api-)[A-Z]+(?=\.example\.test$)', '^([a-z]+)\.\1\.mirror\.test$']}`,
			matches: []string{"API-Prod.example.test.", "Prod.prod.mirror.test"},
			misses:  []string{"prod.example.test", "api-prod.example.test.com", "prod.dev.mirror.test"},
		},
	} {
		t.Run(tt.kind, func(t *testing.T) {
			rules, err := loadTestRouter(tt.kind, tt.options)
			if err != nil {
				t.Fatal(err)
			}
			for _, host := range tt.matches {
				if _, matched := rules.Resolve(routing.Request{Destination: M.ParseSocksaddrHostPort(host, 443)}); !matched {
					t.Errorf("want %q to match", host)
				}
			}
			for _, host := range tt.misses {
				if _, matched := rules.Resolve(routing.Request{Destination: M.ParseSocksaddrHostPort(host, 443)}); matched {
					t.Errorf("unexpected match for %q", host)
				}
			}
		})
	}
}

func TestDomainRoutersRequireDestinationDomain(t *testing.T) {
	for _, tt := range []struct{ kind, options string }{
		{"domain_wildcard", `{patterns: ['*']}`},
		{"domain_regex", `{patterns: ['.*']}`},
	} {
		t.Run(tt.kind, func(t *testing.T) {
			rules, err := loadTestRouter(tt.kind, tt.options)
			if err != nil {
				t.Fatal(err)
			}
			for _, destination := range []M.Socksaddr{
				{Port: 443},
				M.ParseSocksaddr("203.0.113.10:443"),
				M.ParseSocksaddr("[2001:db8::10]:443"),
				{Fqdn: "203.0.113.10.", Port: 443},
			} {
				if _, matched := rules.Resolve(routing.Request{Destination: destination}); matched {
					t.Errorf("unexpected match for %s", destination)
				}
			}
		})
	}
}

func TestPortExpressionMatchesInclusiveRanges(t *testing.T) {
	rules, err := loadTestRouter("port", `{ports: '65535/80,443/8100 - 8000,8101-8110/1,8090-8100,65534-65535'}`)
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		port uint16
		want bool
	}{
		{0, false}, {1, true}, {2, false}, {80, true}, {81, false}, {443, true}, {444, false},
		{7999, false}, {8000, true}, {8100, true}, {8101, true}, {8110, true}, {8111, false},
		{65533, false}, {65534, true}, {65535, true},
	} {
		request := routing.Request{Destination: M.ParseSocksaddrHostPort("2001:db8::1", tt.port)}
		if _, matched := rules.Resolve(request); matched != tt.want {
			t.Errorf("port %d matched = %v, want %v", tt.port, matched, tt.want)
		}
	}
}

func TestRejectInvalidDomainAndPortOptions(t *testing.T) {
	for _, tt := range []struct{ kind, options, want string }{
		{"domain", `{domains: []}`, "domains must be a non-empty list"},
		{"domain_suffix", `{domains: ['*.example.com']}`, "invalid domain name"},
		{"domain_keyword", `{keywords: [' ']}`, "keywords[0] must be a non-empty string"},
		{"domain_wildcard", `{patterns: [true]}`, "patterns[0] must be a non-empty string"},
		{"domain_regex", `{patterns: [null]}`, "patterns[0] must be a non-empty string"},
		{"domain_regex", `{patterns: ['[']}`, "invalid domain regex in patterns[0]"},
		{"port", `{ports: [53]}`, "ports must be a string expression"},
		{"port", `{ports: 53}`, "ports must be a string expression"},
		{"port", `{ports: ''}`, "invalid port expression segment"},
		{"port", `{ports: '0'}`, "expected ports from 1 to 65535"},
		{"port", `{ports: '65536'}`, "expected ports from 1 to 65535"},
		{"port", `{ports: '80//443'}`, "invalid port expression segment"},
		{"port", `{ports: '80-'}`, "invalid port expression segment"},
		{"port", `{ports: '53.1'}`, "invalid port expression segment"},
	} {
		t.Run(tt.kind+" "+tt.options, func(t *testing.T) {
			_, err := loadTestRouter(tt.kind, tt.options)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want %q", err, tt.want)
			}
		})
	}
}

func loadTestRouter(kind, options string) (routing.Rules, error) {
	cfg, err := parseTestConfig(fmt.Appendf(nil, `
outputs: [{key: selected, type: direct}]
input_groups:
  - inputs: [{type: http}]
    routers: [{type: %s, options: %s, output_key: selected}]
`, kind, options))
	if err != nil {
		return nil, err
	}
	return cfg.InputGroups[0].Routers, nil
}
