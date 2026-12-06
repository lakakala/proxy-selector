package config

import (
	"slices"
	"strings"
	"testing"
)

func TestVirtualOutputsResolveNestedForwardReferences(t *testing.T) {
	cfg, err := parseTestConfig([]byte(`
outputs:
  - key: combined
    type: virtual
    options: {output_key: [feed, selected]}
  - key: selected
    type: virtual
    options: {output_key: [feed]}
    selection: {strategy: sticky}
  - key: feed
    type: url
    options: {url: https://example.test/nodes}
input_groups:
  - inputs: [{type: http}]
    routers: [{type: all, output_key: combined}]
`))
	if err != nil {
		t.Fatal(err)
	}
	combined, selected := cfg.Outputs[0], cfg.Outputs[1]
	if !slices.Equal(combined.References, []int{2, 1}) || combined.Selection != nil ||
		!slices.Equal(selected.References, []int{2}) || selected.Selection == nil || selected.Selection.Name != "sticky" {
		t.Fatalf("unexpected virtual outputs %+v and %+v", combined, selected)
	}
}

func TestRejectInvalidVirtualOutputs(t *testing.T) {
	const sources = "outputs:\n  - {key: feed, type: url, options: {url: https://example.test/nodes}}\n"
	for _, test := range []struct{ entry, want string }{
		{"{type: virtual, options: {output_key: [feed]}}", "virtual output requires a key"},
		{"{key: v, type: virtual}", "options.output_key must be a non-empty list"},
		{"{key: v, type: virtual, options: {output_key: [unknown]}}", "references unknown output"},
		{"{key: v, type: virtual, options: {output_key: [feed, feed]}}", "repeats output"},
		{"{key: v, type: virtual, options: {output_key: [feed, null]}}", "output_key[1] must be non-empty"},
		{"{key: feed, type: virtual, options: {output_key: [feed]}}", "duplicates outputs[0].key"},
		{"{key: v, type: virtual, options: {output_key: [v]}}", "virtual output cycle: v -> v"},
		{"{key: v, type: virtual, options: {output_key: [w]}}\n  - {key: w, type: virtual, options: {output_key: [v]}}", "virtual output cycle: v -> w -> v"},
		{"{key: v, type: virtual, options: {output_key: [feed]}, selection: [{strategy: sticky}]}", "cannot unmarshal !!seq"},
	} {
		t.Run(test.entry, func(t *testing.T) {
			_, err := parseTestConfig([]byte(sources + "  - " + test.entry + "\n"))
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %v, want %q", err, test.want)
			}
		})
	}
}
