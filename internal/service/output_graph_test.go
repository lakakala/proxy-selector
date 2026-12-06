package service

import (
	"slices"
	"testing"

	"proxy-selector/internal/config"
	"proxy-selector/internal/outbound"
	"proxy-selector/internal/strategy"
	"proxy-selector/internal/subscription"
)

type countingSelection struct {
	strategy.Stage
	selection strategy.Selection
	requests  []strategy.Request
}

func (s *countingSelection) Select(request strategy.Request) strategy.Selection {
	s.requests = append(s.requests, request)
	return s.selection
}

func TestOutputGraphMemoizesSelectionsAndKeepsFirstCandidateSource(t *testing.T) {
	primary := strategy.Candidate{Node: outbound.Node{Config: subscription.Node{Name: "primary", Host: "shared.test", Port: 123}}}
	duplicate := primary
	duplicate.Node.Config.Name = "duplicate"
	secondary := strategy.Candidate{Node: outbound.Node{Config: subscription.Node{Name: "secondary", Host: "other.test", Port: 123}}}
	var successes []string
	left := &countingSelection{selection: strategy.Selection{
		Candidates: []strategy.Candidate{primary},
		OnSuccess:  func(candidate strategy.Candidate) { successes = append(successes, "left: "+candidate.Node.Config.Name) },
	}}
	right := &countingSelection{selection: strategy.Selection{
		Candidates: []strategy.Candidate{duplicate, secondary},
		OnSuccess: func(candidate strategy.Candidate) {
			successes = append(successes, "right: "+candidate.Node.Config.Name)
		},
	}}
	graph := newOutputGraph(t.TempDir(), []config.Output{
		{Selection: &config.Selection{Stage: left}},
		{Selection: &config.Selection{Stage: right}},
		{References: []int{0, 1}},
		{References: []int{2, 0}},
	}, []int{3})
	if !slices.Equal(graph.physical, []int{0, 1}) || len(graph.probes) != 2 {
		t.Fatalf("physical outputs = %v, probe count = %d", graph.physical, len(graph.probes))
	}
	request := strategy.Request{Protocol: strategy.UDP, Host: "destination.test"}
	selected := graph.selectOutput(3, request)
	if !slices.Equal(selected.Candidates, []strategy.Candidate{primary, secondary}) {
		t.Fatalf("candidates = %+v, want primary and secondary in that order", selected.Candidates)
	}
	for _, side := range []*countingSelection{left, right} {
		if !slices.Equal(side.requests, []strategy.Request{request}) {
			t.Fatalf("requests made to source = %v, want one with original protocol and host", side.requests)
		}
	}
	if selected.OnSuccess == nil {
		t.Fatal("missing success callbacks")
	}
	selected.OnSuccess(selected.Candidates[0])
	selected.OnSuccess(selected.Candidates[1])
	if !slices.Equal(successes, []string{"left: primary", "right: secondary"}) {
		t.Fatalf("successes = %v", successes)
	}
}

func TestOutputGraphKeepsDirectAndDetouredCopiesOfNode(t *testing.T) {
	cfg, err := config.Parse([]byte(`
data: ./data
outputs:
  - {key: plain, type: socks5, options: {server: 'relay.test:1080'}}
  - {key: chained, type: socks5, detour: local, options: {server: 'relay.test:1080'}}
  - {key: local, type: direct}
  - {key: combined, type: virtual, options: {output_key: [plain, chained]}}
input_groups:
  - inputs: [{type: http}]
    routers: [{type: all, output_key: combined}]
`))
	if err != nil {
		t.Fatal(err)
	}
	graph := newOutputGraph(cfg.DataDir, cfg.Outputs, cfg.InputGroups[0].Routers.OutputIndices())
	if err := graph.load(t.Context()); err != nil {
		t.Fatal(err)
	}
	candidates := graph.selectOutput(3, strategy.Request{Protocol: strategy.TCP}).Candidates
	if len(candidates) != 2 || candidates[0].Node.Detour != nil || candidates[1].Node.Key().Detour != "local" {
		t.Fatalf("combined output candidates = %+v", candidates)
	}
}
