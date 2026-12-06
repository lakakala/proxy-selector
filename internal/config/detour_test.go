package config

import (
	"strings"
	"testing"
)

func TestDetourResolvesForwardReferences(t *testing.T) {
	cfg, err := parseTestConfig([]byte(`
outputs:
  - {key: exit, type: url, detour: relay, options: {url: https://example.test/nodes}}
  - {key: relay, type: virtual, options: {output_key: [first]}}
  - {key: first, type: socks5, detour: local, options: {server: '192.0.2.1:1080'}}
  - {key: local, type: direct, options: {}, selection: {strategy: failover}}
  - {key: drop, type: blackhole}
input_groups:
  - inputs: [{type: http}]
    routers:
      - {type: domain, options: {domains: [blocked.example]}, output_key: drop}
      - {type: all, output_key: exit}
`))
	if err != nil {
		t.Fatal(err)
	}
	if outputs := cfg.Outputs; outputs[0].Detour == nil || *outputs[0].Detour != 1 ||
		outputs[2].Detour == nil || *outputs[2].Detour != 3 ||
		outputs[3].Type != OutputDirect || outputs[3].Selection == nil || outputs[4].Type != OutputBlackhole {
		t.Fatalf("unexpected outputs %+v", outputs)
	}
}

func TestRejectInvalidDetourAndBuiltinOutputs(t *testing.T) {
	const server = "options: {server: '192.0.2.1:1080'}"
	const drop = "\n  - {key: drop, type: blackhole}"
	for _, tt := range []struct {
		name string
		body string
		want string
	}{
		{"empty", "{type: socks5, detour: '', " + server + "}", "detour must specify one non-empty output key"},
		{"null", "{type: socks5, detour: null, " + server + "}", "detour must specify one non-empty output key"},
		{"missing", "{type: socks5, detour: unknown, " + server + "}", "references unknown output"},
		{"self", "{key: a, type: socks5, detour: a, " + server + "}", "output dependency cycle: a -> a"},
		{"cycle", "{key: a, type: socks5, detour: b, " + server + "}\n  - {key: b, type: virtual, options: {output_key: [a]}}", "output dependency cycle: a -> b -> a"},
		{"direct detour", "{type: direct, detour: out}", "direct output cannot configure detour"},
		{"virtual detour", "{key: v, type: virtual, detour: out}", "virtual output cannot configure detour"},
		{"blackhole detour", "{type: blackhole, detour: out}", "blackhole output cannot configure detour"},
		{"blackhole prefix", "{type: socks5, detour: drop, " + server + "}" + drop, "detour references blackhole output"},
		{"blackhole candidate", "{key: v, type: virtual, options: {output_key: [drop]}}" + drop, "output_key[0] references blackhole output"},
		{"blackhole policy", "{type: blackhole, selection: {strategy: sticky}}", "blackhole output cannot configure selection"},
		{"unexpected option", "{type: direct, options: {server: '192.0.2.1:1080'}}", "field server"},
		{"implicit direct", "{type: direct}\n  - {type: socks5, " + server + "}", "input_groups is required"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parseTestConfig([]byte("outputs:\n  - " + tt.body + "\n"))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want %q", err, tt.want)
			}
		})
	}
}
