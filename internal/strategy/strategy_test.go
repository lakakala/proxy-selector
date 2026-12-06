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
	entry := p.members[node.Key()]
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

func TestDetourProbeReadsRoundRobinOrderWithBothTransports(t *testing.T) {
	s, err := NewRoundRobin(RoundRobinOptions{Probe: DefaultProbeOptions(), BatchSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	pool := s.(*roundRobin).probePool
	a, b, c := testNode("udp-only", 1), testNode("b", 2), testNode("c", 3)
	s.UpdateNodes([]outbound.Node{a, b, c})
	for _, node := range []outbound.Node{a, b, c} {
		healthy(pool, node, UDP, ms)
	}
	healthy(pool, b, TCP, ms)
	healthy(pool, c, TCP, ms)
	probe := Request{Protocol: UDP, RequireTCP: true, ReadOnly: true}
	requireOrder(t, s.Select(probe), "b", "c")
	requireOrder(t, s.Select(probe), "b", "c")
	probe.ReadOnly = false
	requireOrder(t, s.Select(probe), "b", "c")
	requireOrder(t, s.Select(probe), "c", "b")
}

func TestPrefixRefreshRejectsStaleProbeResults(t *testing.T) {
	pool, err := newProbePool(DefaultProbeOptions())
	if err != nil {
		t.Fatal(err)
	}
	a := testNode("chained", 1)
	a.Detour = &outbound.Detour{Key: "prefix"}
	pool.UpdateNodes([]outbound.Node{a})
	healthy(pool, a, TCP, ms)
	old := resultFor(pool, a)
	a.Detour = &outbound.Detour{Key: "prefix"}
	pool.UpdateNodes([]outbound.Node{a})
	if current, _, _ := pool.record(old, TCP, ms, true, time.Now()); current {
		t.Fatal("health from the previous prefix was recorded")
	}
	requireOrder(t, Selection{Candidates: pool.candidates(Request{Protocol: TCP}, nil)})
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

	first := s.Select(Request{Protocol: TCP, Host: "Example.COM."})
	requireOrder(t, first, "a", "b")
	requireOrder(t, s.Select(Request{Protocol: UDP, Host: "example.com"}), "b", "a")
	first.OnSuccess(first.Candidates[0])
	requireOrder(t, s.Select(Request{Protocol: UDP, Host: "example.com"}), "a", "b")

	target := resultFor(s.probePool, a)
	s.record(target, UDP, 0, false, time.Now())
	udp := s.Select(Request{Protocol: UDP, Host: "example.com"})
	requireOrder(t, udp, "b")
	udp.OnSuccess(udp.Candidates[0])
	requireOrder(t, s.Select(Request{Protocol: TCP, Host: "example.com"}), "b", "a")

	s.bindings["example.com"] = binding{member: resultFor(s.probePool, b).member, expires: time.Now().Add(-time.Second)}
	requireOrder(t, s.Select(Request{Protocol: TCP, Host: "example.com"}), "a", "b")
	s.UpdateNodes([]outbound.Node{b})
	first.OnSuccess(first.Candidates[0])
	requireOrder(t, s.Select(Request{Protocol: TCP, Host: "example.com"}), "b")
}

func TestLowestLatencyLimitAndLatestDelay(t *testing.T) {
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

	ranked := s.Select(Request{Protocol: TCP})
	requireOrder(t, ranked, "a", "b")
	if ranked.Candidates[0].health.latency != 10*ms {
		t.Fatalf("latest latency = %v, want 10ms", ranked.Candidates[0].health.latency)
	}

	// Mihomo-aligned: latest probe latency replaces previous value directly without EWMA smoothing.
	healthy(s.probePool, a, TCP, 60*ms)
	requireOrder(t, s.Select(Request{Protocol: TCP}), "b")
	healthy(s.probePool, a, TCP, 20*ms)
	requireOrder(t, s.Select(Request{Protocol: TCP}), "a", "b")
	requireOrder(t, s.Select(Request{Protocol: UDP}), "c")

	s.UpdateNodes([]outbound.Node{b, a, c})
	requireOrder(t, s.Select(Request{Protocol: TCP}), "b", "a")
}

func TestLowestLatencyTolerance(t *testing.T) {
	active, err := NewLowestLatency(LowestLatencyOptions{Probe: DefaultProbeOptions(), Tolerance: 50 * ms})
	if err != nil {
		t.Fatal(err)
	}
	s := active.(*lowestLatency)
	a, b, c := testNode("a", 1), testNode("b", 2), testNode("c", 3)
	s.UpdateNodes([]outbound.Node{a, b, c})
	healthy(s.probePool, a, TCP, 100*ms)
	healthy(s.probePool, b, TCP, 120*ms)
	healthy(s.probePool, c, TCP, 180*ms)

	// ReadOnly probe does not pin a selection before normal traffic arrives.
	requireOrder(t, s.Select(Request{Protocol: TCP, ReadOnly: true}), "a", "b", "c")
	healthy(s.probePool, b, TCP, 90*ms)
	requireOrder(t, s.Select(Request{Protocol: TCP}), "b", "a", "c")

	// Faster node within tolerance (90 - 40 = 50ms <= 50ms) keeps pinned "b".
	healthy(s.probePool, a, TCP, 40*ms)
	requireOrder(t, s.Select(Request{Protocol: TCP}), "b", "a", "c")
	requireOrder(t, s.Select(Request{Protocol: TCP, ReadOnly: true}), "b", "a", "c")

	// Faster node exceeding tolerance (90 - 39 = 51ms > 50ms) switches pin to "a".
	healthy(s.probePool, a, TCP, 39*ms)
	requireOrder(t, s.Select(Request{Protocol: TCP, ReadOnly: true}), "a", "b", "c")
	// ReadOnly did not update pin yet; a normal request commits the new pin.
	requireOrder(t, s.Select(Request{Protocol: TCP}), "a", "b", "c")

	// Pin switches immediately if the pinned node becomes unhealthy.
	s.record(resultFor(s.probePool, a), TCP, 0, false, time.Now())
	requireOrder(t, s.Select(Request{Protocol: TCP}), "b", "c")

	// All nodes failing clears the pin so recovery picks the fastest node cleanly.
	s.record(resultFor(s.probePool, b), TCP, 0, false, time.Now())
	s.record(resultFor(s.probePool, c), TCP, 0, false, time.Now())
	requireOrder(t, s.Select(Request{Protocol: TCP}))
	healthy(s.probePool, b, TCP, 100*ms)
	healthy(s.probePool, c, TCP, 80*ms)
	requireOrder(t, s.Select(Request{Protocol: TCP}), "c", "b")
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
	requireOrder(t, Selection{Candidates: p.candidates(Request{Protocol: TCP}, nil)}, "renamed")
	requireOrder(t, Selection{Candidates: p.candidates(Request{Protocol: UDP}, nil)})
	if current, _, _ := p.record(oldA, TCP, 30*ms, true, time.Now()); !current {
		t.Fatal("same configuration should accept the pending probe")
	}
	if current, _, _ := p.record(oldB, UDP, ms, true, time.Now()); current {
		t.Fatal("changed configuration accepted a stale probe")
	}

	p.UpdateNodes([]outbound.Node{b})
	p.UpdateNodes([]outbound.Node{a, b})
	if current, _, _ := p.record(oldA, TCP, ms, true, time.Now()); current {
		t.Fatal("removed and re-added node accepted a probe from its prior membership")
	}
	requireOrder(t, Selection{Candidates: p.candidates(Request{Protocol: TCP}, nil)})
}
