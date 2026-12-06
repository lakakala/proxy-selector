package strategy

import (
	"testing"
	"time"

	"proxy-selector/internal/outbound"
)

func TestSelectFromFiltersAndOrdersPreviousCandidates(t *testing.T) {
	probe := DefaultProbeOptions()
	first, err := NewLowestLatency(LowestLatencyOptions{Probe: probe, MaxLatency: 25 * ms})
	if err != nil {
		t.Fatal(err)
	}
	last, err := NewRoundRobin(RoundRobinOptions{Probe: probe, BatchSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	latency, rotation := first.(*lowestLatency), last.(*roundRobin)
	a, b, c := testNode("a", 1), testNode("b", 2), testNode("c", 3)
	first.UpdateNodes([]outbound.Node{a, b, c})
	last.UpdateNodes([]outbound.Node{a, b, c})
	healthy(latency.probePool, a, TCP, 20*ms)
	healthy(latency.probePool, b, TCP, 10*ms)
	healthy(latency.probePool, c, TCP, 30*ms)
	healthy(latency.probePool, a, UDP, 10*ms)
	healthy(latency.probePool, c, UDP, 5*ms)
	for _, node := range []outbound.Node{a, b, c} {
		healthy(rotation.probePool, node, TCP, 10*ms)
	}
	healthy(rotation.probePool, a, UDP, 10*ms)
	healthy(rotation.probePool, b, UDP, 10*ms)

	selectBoth := func(request Request) Selection { return SelectFrom(last, request, first.Select(request)) }
	tcp := Request{Protocol: TCP}
	requireOrder(t, selectBoth(tcp), "b", "a")
	requireOrder(t, selectBoth(tcp), "a", "b")
	requireOrder(t, selectBoth(tcp), "b", "a")
	requireOrder(t, selectBoth(Request{Protocol: UDP}), "a")

	for _, node := range []outbound.Node{a, b} {
		latency.record(resultFor(latency.probePool, node), TCP, 0, false, time.Now())
	}
	requireOrder(t, selectBoth(tcp))
	if got := rotation.cursor[TCP].Load(); got != 3 {
		t.Fatalf("round robin cursor advanced past an empty selection: %d", got)
	}
}

func TestSelectFromReportsSuccessfulCandidateToEachStickyStage(t *testing.T) {
	options := StickyOptions{Probe: DefaultProbeOptions(), TTL: time.Minute}
	first, err := NewSticky(options)
	if err != nil {
		t.Fatal(err)
	}
	last, err := NewSticky(options)
	if err != nil {
		t.Fatal(err)
	}
	a, b := testNode("a", 1), testNode("b", 2)
	first.UpdateNodes([]outbound.Node{a, b})
	duplicate := a
	duplicate.Config.Name = "alternate name for a"
	last.UpdateNodes([]outbound.Node{duplicate, b})
	for _, stage := range []Stage{first, last} {
		pool := stage.(*sticky).probePool
		for _, protocol := range []Protocol{TCP, UDP} {
			healthy(pool, a, protocol, 10*ms)
			healthy(pool, b, protocol, 20*ms)
		}
	}

	tcp := Request{Protocol: TCP, Host: "Example.COM."}
	selected := SelectFrom(last, tcp, first.Select(tcp))
	requireOrder(t, selected, "a", "b")
	if selected.OnSuccess == nil {
		t.Fatal("selection omitted sticky success callbacks")
	}
	selected.OnSuccess(selected.Candidates[1])
	udp := Request{Protocol: UDP, Host: "example.com"}
	requireOrder(t, first.Select(udp), "b", "a")
	requireOrder(t, last.Select(udp), "b", "alternate name for a")
	requireOrder(t, SelectFrom(last, udp, first.Select(udp)), "b", "a")
}

func TestSelectFromPropagatesFailureAndTouchesLazyStage(t *testing.T) {
	probe := DefaultProbeOptions()
	probe.MaxFailedTimes = 2
	probe.Lazy = true
	first, err := NewFailover(FailoverOptions{Probe: probe})
	if err != nil {
		t.Fatal(err)
	}
	last, err := NewFailover(FailoverOptions{Probe: probe})
	if err != nil {
		t.Fatal(err)
	}
	a := testNode("a", 1)
	first.UpdateNodes([]outbound.Node{a})
	last.UpdateNodes([]outbound.Node{a})

	// Empty upstream still wakes the lazy downstream stage on a non-ReadOnly request.
	SelectFrom(last, Request{Protocol: TCP}, Selection{})
	if !last.(*failover).queued {
		t.Fatal("SelectFrom did not wake lazy downstream stage")
	}

	firstPool := first.(*failover).probePool
	lastPool := last.(*failover).probePool
	firstPool.queued, lastPool.queued = false, false
	firstPool.rounds, lastPool.rounds = 1, 1
	firstPool.lastRoundEnd, lastPool.lastRoundEnd = time.Now(), time.Now()
	healthy(firstPool, a, TCP, 10*ms)
	healthy(lastPool, a, TCP, 10*ms)

	selected := SelectFrom(last, Request{Protocol: TCP}, first.Select(Request{Protocol: TCP}))
	if selected.OnFailure == nil {
		t.Fatal("missing OnFailure callback on composed selection")
	}
	selected.OnFailure(selected.Candidates[0])
	if firstPool.queued || lastPool.queued {
		t.Fatal("forced probe triggered before reaching max_failed_times")
	}
	selected.OnFailure(selected.Candidates[0])
	if !firstPool.queued || !lastPool.queued {
		t.Fatalf("forced probe did not propagate to both stages: first=%t last=%t", firstPool.queued, lastPool.queued)
	}
}
