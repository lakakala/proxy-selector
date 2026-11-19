package strategy

import (
	"slices"
	"testing"
	"time"

	"proxy-selector/internal/outbound"
	"proxy-selector/internal/subscription"
)

const ms = time.Millisecond

func testNode(name string, port uint16) outbound.Node {
	return outbound.Node{Config: subscription.Node{Type: subscription.TypeShadowsocks, Name: name, Host: "example.com", Port: port}}
}

func resultFor(p *probePool, node outbound.Node) probeTarget {
	entry := p.members[node.Config.Key()]
	return probeTarget{member: entry, node: node}
}

func healthy(p *probePool, node outbound.Node, protocol Protocol, latency time.Duration) {
	p.record(resultFor(p, node), protocol, latency, true, time.Now())
}

func requireOrder(t *testing.T, selection Selection, want ...string) {
	t.Helper()
	var got []string
	for _, candidate := range selection.Candidates {
		got = append(got, candidate.Node.Config.Name)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("candidate order %v, want %v", got, want)
	}
}

func TestStickyAcrossProtocolsAndExpiry(t *testing.T) {
	active, err := NewSticky(StickyOptions{Probe: DefaultProbeOptions(), TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	s := active.(*sticky)
	a, b := testNode("a", 1), testNode("b", 2)
	s.UpdateNodes([]outbound.Node{a, b})
	healthy(s.probePool, a, TCP, 10*ms)
	healthy(s.probePool, b, TCP, 20*ms)
	healthy(s.probePool, a, UDP, 40*ms)
	healthy(s.probePool, b, UDP, 5*ms)

	first := s.Select(Request{TCP, "Example.COM."})
	requireOrder(t, first, "a", "b")
	requireOrder(t, s.Select(Request{UDP, "example.com"}), "b", "a")
	first.OnSuccess(first.Candidates[0])
	requireOrder(t, s.Select(Request{UDP, "example.com"}), "a", "b")

	target := resultFor(s.probePool, a)
	s.record(target, UDP, 0, false, time.Now())
	udp := s.Select(Request{UDP, "example.com"})
	requireOrder(t, udp, "b")
	udp.OnSuccess(udp.Candidates[0])
	requireOrder(t, s.Select(Request{TCP, "example.com"}), "b", "a")

	s.bindings["example.com"] = binding{member: resultFor(s.probePool, b).member, expires: time.Now().Add(-time.Second)}
	requireOrder(t, s.Select(Request{TCP, "example.com"}), "a", "b")
	s.UpdateNodes([]outbound.Node{b})
	first.OnSuccess(first.Candidates[0])
	requireOrder(t, s.Select(Request{TCP, "example.com"}), "b")
}

func TestLowestLatencyLimitAndSmoothing(t *testing.T) {
	active, err := NewLowestLatency(LowestLatencyOptions{Probe: DefaultProbeOptions(), MaxLatency: 25 * ms})
	if err != nil {
		t.Fatal(err)
	}
	s := active.(*lowestLatency)
	a, b, c := testNode("a", 1), testNode("b", 2), testNode("c", 3)
	s.UpdateNodes([]outbound.Node{a, b, c})
	healthy(s.probePool, a, TCP, 10*ms)
	healthy(s.probePool, b, TCP, 20*ms)
	healthy(s.probePool, c, TCP, 30*ms)
	healthy(s.probePool, c, UDP, 10*ms)
	healthy(s.probePool, a, TCP, 60*ms)

	ranked := s.Select(Request{Protocol: TCP})
	requireOrder(t, ranked, "a", "b")
	if ranked.Candidates[0].health.latency != 20*ms {
		t.Fatalf("smoothed latency = %v, want 20ms", ranked.Candidates[0].health.latency)
	}
	requireOrder(t, s.Select(Request{Protocol: UDP}), "c")

	s.UpdateNodes([]outbound.Node{b, a, c})
	requireOrder(t, s.Select(Request{Protocol: TCP}), "b", "a")
}

func TestRoundRobinBatchesAndIndependentCursors(t *testing.T) {
	active, err := NewRoundRobin(RoundRobinOptions{Probe: DefaultProbeOptions(), BatchSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	s := active.(*roundRobin)
	a, b, c := testNode("a", 1), testNode("b", 2), testNode("c", 3)
	s.UpdateNodes([]outbound.Node{a, b, c})
	for _, node := range []outbound.Node{a, b, c} {
		healthy(s.probePool, node, TCP, time.Second)
	}
	healthy(s.probePool, a, UDP, time.Second)
	healthy(s.probePool, c, UDP, time.Second)

	for _, want := range [][]string{
		{"a", "b", "c"}, {"a", "b", "c"}, {"b", "c", "a"}, {"b", "c", "a"},
		{"c", "a", "b"}, {"c", "a", "b"}, {"a", "b", "c"},
	} {
		requireOrder(t, s.Select(Request{Protocol: TCP}), want...)
	}
	requireOrder(t, s.Select(Request{Protocol: UDP}), "a", "c")
	requireOrder(t, s.Select(Request{Protocol: UDP}), "a", "c")
	requireOrder(t, s.Select(Request{Protocol: UDP}), "c", "a")
}

func TestFailoverWaitsBeforeRestoringPriority(t *testing.T) {
	active, err := NewFailover(FailoverOptions{Probe: DefaultProbeOptions(), FailbackDelay: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	s := active.(*failover)
	a, b := testNode("a", 1), testNode("b", 2)
	s.UpdateNodes([]outbound.Node{a, b})
	healthy(s.probePool, a, TCP, time.Second)
	healthy(s.probePool, b, TCP, ms)
	request := Request{Protocol: TCP}
	requireOrder(t, s.Select(request), "a", "b")
	target := resultFor(s.probePool, a)
	s.record(target, TCP, 0, false, time.Now())
	requireOrder(t, s.Select(request), "b")
	healthy(s.probePool, a, TCP, time.Second)
	requireOrder(t, s.Select(request), "b", "a")

	s.record(target, TCP, 0, false, time.Now().Add(-2*time.Minute))
	s.record(target, TCP, time.Second, true, time.Now().Add(-time.Minute))
	requireOrder(t, s.Select(request), "a", "b")
}

func TestRefreshKeepsHealthAndDiscardsStaleProbeResults(t *testing.T) {
	p, err := newProbePool(DefaultProbeOptions())
	if err != nil {
		t.Fatal(err)
	}
	a, b := testNode("a", 1), testNode("b", 2)
	p.UpdateNodes([]outbound.Node{a, b})
	oldA, oldB := resultFor(p, a), resultFor(p, b)
	healthy(p, a, TCP, 10*ms)
	healthy(p, b, UDP, 20*ms)

	a.Config.Name = "renamed"
	b.Config.Password = "changed"
	p.UpdateNodes([]outbound.Node{b, a})
	requireOrder(t, Selection{Candidates: p.candidates(TCP)}, "renamed")
	requireOrder(t, Selection{Candidates: p.candidates(UDP)})
	if !p.record(oldA, TCP, 30*ms, true, time.Now()) {
		t.Fatal("same configuration should accept the pending probe")
	}
	if p.record(oldB, UDP, ms, true, time.Now()) {
		t.Fatal("changed configuration accepted a stale probe")
	}

	p.UpdateNodes([]outbound.Node{b})
	p.UpdateNodes([]outbound.Node{a, b})
	if p.record(oldA, TCP, ms, true, time.Now()) {
		t.Fatal("removed and re-added node accepted a probe from its prior membership")
	}
	requireOrder(t, Selection{Candidates: p.candidates(TCP)})
}
