package config

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/routing"
	"proxy-selector/internal/strategy"
)

func TestFlatRoutersResolveFirstMatch(t *testing.T) {
	cfg, err := parseTestConfig([]byte(`
outputs:
  - {key: main, type: url, options: {url: https://example.test/main}}
  - {key: dns, type: url, options: {url: https://example.test/dns}}
  - {key: domain, type: url, options: {url: https://example.test/domain}}
input_groups:
  - inputs: [{type: socks5}, {type: http}]
    routers:
      - type: and
        options:
          conditions:
            - {type: protocol, options: {protocols: [udp]}}
            - {type: port, options: {ports: '53'}}
            - {type: cidr, options: {cidrs: ['10.0.0.0/8', '2001:db8::/32'], no_resolve: true}}
        output_key: dns
      - type: domain
        options: {domains: ['Example.org.']}
        output_key: domain
      - type: and
        options:
          conditions:
            - {type: domain_wildcard, options: {patterns: ['*.example.com']}}
            - {type: port, options: {ports: '443/8000-8100,8443'}}
        output_key: domain
      - {type: all, output_key: main}
  - inputs: [{type: http, options: {listen: '127.0.0.1:8081'}}]
    routers:
      - {type: protocol, options: {protocols: [tcp]}, output_key: main}
`))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.InputGroups) != 2 || len(cfg.InputGroups[0].Inputs) != 2 {
		t.Fatal("expected two groups and two inputs in the first group")
	}
	rules := cfg.InputGroups[0].Routers
	if got := rules.OutputIndices(); !slices.Equal(got, []int{1, 2, 2, 0}) {
		t.Fatalf("route outputs = %v", got)
	}
	for _, test := range []struct {
		protocol strategy.Protocol
		target   string
		output   string
	}{
		{strategy.UDP, "10.1.2.3:53", "dns"},
		{strategy.UDP, "[2001:db8::1]:53", "dns"},
		{strategy.UDP, "10.1.2.3:54", "main"},
		{strategy.UDP, "192.0.2.1:53", "main"},
		{strategy.TCP, "10.1.2.3:53", "main"},
		{strategy.UDP, "EXAMPLE.ORG.:53", "domain"},
		{strategy.TCP, "deep.sub.Example.COM.:443", "domain"},
		{strategy.TCP, "sub.example.com:8000", "domain"},
		{strategy.TCP, "sub.example.com:8100", "domain"},
		{strategy.TCP, "sub.example.com:8101", "main"},
		{strategy.TCP, "sub.example.com:8443", "domain"},
		{strategy.TCP, "example.com:443", "main"},
		{strategy.TCP, "otherexample.com:443", "main"},
	} {
		request := routing.Request{Protocol: test.protocol, Destination: M.ParseSocksaddr(test.target)}
		if index, ok := rules.Resolve(request); !ok || cfg.Outputs[index].Key != test.output {
			t.Errorf("%s %s routes to output index %d (matched %v), want %q", test.protocol, test.target, index, ok, test.output)
		}
	}
	if _, ok := cfg.InputGroups[1].Routers.Resolve(routing.Request{Protocol: strategy.UDP}); ok {
		t.Fatal("TCP-only group matched UDP")
	}
}

var testRouterID atomic.Uint32

func TestLogicalRoutersUseRegisteredConditionsAndShortCircuit(t *testing.T) {
	type conditionOptions struct {
		Index int  `yaml:"index"`
		Match bool `yaml:"match"`
	}
	var visited []int
	name := fmt.Sprintf("test-condition-%d", testRouterID.Add(1))
	if err := RegisterRouter(name, func(options conditionOptions) (routing.Matcher, error) {
		return func(routing.Request) bool {
			visited = append(visited, options.Index)
			return options.Match
		}, nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		kind        string
		conditions  []bool
		wantMatch   bool
		wantVisited []int
	}{
		{"and", []bool{true, true, true}, true, []int{0, 1, 2}},
		{"and", []bool{true, false, true}, false, []int{0, 1}},
		{"or", []bool{false, false, false}, false, []int{0, 1, 2}},
		{"or", []bool{false, true, false}, true, []int{0, 1}},
		{"not", []bool{true}, false, []int{0}},
		{"not", []bool{false}, true, []int{0}},
	} {
		t.Run(fmt.Sprintf("%s %v", tt.kind, tt.conditions), func(t *testing.T) {
			var conditions []string
			for i, match := range tt.conditions {
				conditions = append(conditions, fmt.Sprintf("{type: %s, options: {index: %d, match: %t}}", name, i, match))
			}
			rules, err := loadTestRouter(tt.kind, "{conditions: ["+strings.Join(conditions, ", ")+"]}")
			if err != nil {
				t.Fatal(err)
			}
			visited = nil
			if _, matched := rules.Resolve(routing.Request{}); matched != tt.wantMatch || !slices.Equal(visited, tt.wantVisited) {
				t.Fatalf("matched %v and visited %v, want %v and %v", matched, visited, tt.wantMatch, tt.wantVisited)
			}
		})
	}
}

func TestRegisterRouterDecodesTypedOptions(t *testing.T) {
	type options struct {
		Minimum uint16 `yaml:"minimum"`
	}
	name := fmt.Sprintf("test-minimum-port-%d", testRouterID.Add(1))
	builds := 0
	factory := func(config options) (routing.Matcher, error) {
		builds++
		if config.Minimum == 0 {
			return nil, errors.New("minimum must be positive")
		}
		return func(request routing.Request) bool {
			return request.Destination.Port >= config.Minimum
		}, nil
	}
	if err := RegisterRouter(name, factory); err != nil {
		t.Fatal(err)
	}
	if err := RegisterRouter(name, factory); err == nil || !strings.Contains(err.Error(), "already registered") {
		t.Fatalf("duplicate registration error = %v", err)
	}
	const body = `
outputs: [{key: feed, type: url, options: {url: https://example.test/nodes}}]
input_groups:
  - inputs: [{type: http}]
    routers:
      - type: %s
        options: {minimum: 1024}
        output_key: feed
`
	cfg, err := parseTestConfig(fmt.Appendf(nil, body, name))
	if err != nil {
		t.Fatal(err)
	}
	rules := cfg.InputGroups[0].Routers
	for _, port := range []uint16{80, 1024, 2048} {
		if _, got := rules.Resolve(routing.Request{Destination: M.Socksaddr{Port: port}}); got != (port >= 1024) {
			t.Errorf("custom router returned %v for port %d", got, port)
		}
	}
	if builds != 1 {
		t.Fatalf("custom matcher built %d times, want once", builds)
	}
	invalid := strings.Replace(body, "minimum: 1024", "unexpected: 1024", 1)
	if _, err := parseTestConfig(fmt.Appendf(nil, invalid, name)); err == nil || !strings.Contains(err.Error(), "field unexpected") {
		t.Fatalf("unknown custom option error = %v", err)
	}
}

func TestRejectInvalidRoutersAndOldGroupFields(t *testing.T) {
	const outputs = "outputs: [{key: feed, type: url, options: {url: https://example.test/nodes}}]\n"
	const group = "input_groups: [{inputs: [{type: http}], %s}]\n"
	for _, test := range []struct{ fields, want string }{
		{"routers: []", "routers must be a non-empty list"},
		{"routers: null", "routers must be a non-empty list"},
		{"routers: [null]", "routers[0] must specify a router"},
		{"router: [{type: all, output_key: feed}]", "field router"},
		{"routers: [{type: all, router: [{type: all, output_key: feed}]}]", "field router"},
		{"routers: [{output_key: feed}]", "unknown router type"},
		{"routers: [{type: unregistered, output_key: feed}]", "unknown router type"},
		{"routers: [{type: all}]", "output_key must specify one output key"},
		{"routers: [{type: all, output_key: null}]", "output_key must specify one output key"},
		{"routers: [{type: all, output_key: 123}]", "output_key must specify one output key"},
		{"routers: [{type: all, output_key: [feed]}]", "output_key must specify one output key"},
		{"routers: [{type: and, options: {conditions: [{type: all}]}}]", "output_key must specify one output key"},
		{"routers: [{type: all, output_key: missing}]", "references unknown output"},
		{"routers: [{type: all, output_key: feed, routers: []}]", "field routers"},
		{"routers: [{type: all, output_key: feed, routers: null}]", "field routers"},
		{"routers: [{type: all, routers: [{type: all, output_key: feed}]}]", "field routers"},
		{"routers: [{type: all, options: {ports: '443'}, output_key: feed}]", "field ports"},
		{"routers: [{type: protocol, options: {protocols: [icmp]}, output_key: feed}]", "unknown protocol"},
		{"routers: [{type: cidr, options: {cidrs: ['10.0.0.0/33']}, output_key: feed}]", "invalid CIDR"},
		{"routers: [{type: domain, options: {domains: ['*.test']}, output_key: feed}]", "invalid domain name"},
		{"selection: [{strategy: sticky}]", "selection has moved to outputs[].selection"},
		{"output_key: [feed]", "output_key belongs on each router"},
	} {
		t.Run(test.fields, func(t *testing.T) {
			_, err := parseTestConfig(fmt.Appendf(nil, outputs+group, test.fields))
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %v, want %q", err, test.want)
			}
		})
	}
}

func TestRejectInvalidLogicalConditions(t *testing.T) {
	for _, tt := range []struct{ kind, options, want string }{
		{"and", "{}", "conditions must be a non-empty list"},
		{"or", "{conditions: []}", "conditions must be a non-empty list"},
		{"and", "{conditions: [null]}", "conditions[0] must specify a matcher"},
		{"not", "{conditions: []}", "conditions must contain exactly one matcher"},
		{"not", "{conditions: [{type: all}, {type: all}]}", "conditions must contain exactly one matcher"},
		{"and", "{conditions: [{type: or, options: {conditions: [{type: all}]}}]}", "logical router \"or\" cannot be used as a condition"},
		{"or", "{conditions: [{type: all, output_key: selected}]}", "a router condition cannot specify output_key"},
		{"not", "{conditions: [{type: all, output_key: null}]}", "a router condition cannot specify output_key"},
		{"or", "{conditions: [{type: all, routers: [{type: all}]}]}", "field routers"},
		{"and", "{conditions: [{type: missing}]}", "unknown router type \"missing\""},
		{"or", "{conditions: [{type: protocol, options: {protocols: [icmp]}}]}", "unknown protocol"},
		{"and", "{conditions: [{type: all, options: {unexpected: true}}]}", "field unexpected"},
	} {
		t.Run(tt.kind+" "+tt.options, func(t *testing.T) {
			if _, err := loadTestRouter(tt.kind, tt.options); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want %q", err, tt.want)
			}
		})
	}
}

type staticResolver map[string][]netip.Addr

func (r staticResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	if ips, ok := r[host]; ok {
		return ips, nil
	}
	return nil, errors.New("not found")
}

func TestResolveMatchReturnsRuleMetadataAndResolvedIP(t *testing.T) {
	const body = `
outputs:
  - {key: direct, type: direct}
  - {key: main, type: url, options: {url: https://example.test/nodes}}
input_groups:
  - inputs: [{type: socks5}]
    routers:
      - {type: domain_suffix, options: {domains: ["direct.example"]}, output_key: direct}
      - {type: cidr, options: {cidrs: ["198.51.100.0/24"]}, output_key: direct}
      - {type: all, output_key: main}
`
	cfg, err := parseTestConfig([]byte(body))
	if err != nil {
		t.Fatal(err)
	}
	rules := cfg.InputGroups[0].Routers

	// Domain rule matches without triggering DNS resolution.
	match, ok := rules.ResolveMatch(routing.Request{
		Protocol:    strategy.TCP,
		Destination: M.ParseSocksaddrHostPort("api.direct.example", 443),
		Resolver:    staticResolver{"api.direct.example": {netip.MustParseAddr("198.51.100.10")}},
	})
	if !ok || match.RuleIndex != 0 || match.RuleType != "domain_suffix" || cfg.Outputs[match.OutputIndex].Key != "direct" || match.ResolvedIP.IsValid() {
		t.Fatalf("domain match = %+v, ok=%v", match, ok)
	}

	// CIDR rule resolves domain and records ResolvedIP.
	match, ok = rules.ResolveMatch(routing.Request{
		Protocol:    strategy.TCP,
		Destination: M.ParseSocksaddrHostPort("resolved.example", 443),
		Resolver:    staticResolver{"resolved.example": {netip.MustParseAddr("198.51.100.42")}},
	})
	if !ok || match.RuleIndex != 1 || match.RuleType != "cidr" || match.ResolvedIP != netip.MustParseAddr("198.51.100.42") {
		t.Fatalf("cidr resolved match = %+v, ok=%v", match, ok)
	}

	// Literal IP does not mark ResolvedIP as DNS-resolved.
	match, ok = rules.ResolveMatch(routing.Request{
		Protocol:    strategy.TCP,
		Destination: M.ParseSocksaddrHostPort("198.51.100.99", 443),
	})
	if !ok || match.RuleIndex != 1 || match.RuleType != "cidr" || match.ResolvedIP.IsValid() {
		t.Fatalf("literal ip match = %+v, ok=%v", match, ok)
	}
}
