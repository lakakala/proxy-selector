package strategy

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/outbound"
)

type probeEvent struct {
	node     string
	protocol Protocol
	address  string
}

type probeDialer struct {
	name   string
	events chan<- probeEvent
}

func (d probeDialer) DialTCP(ctx context.Context, dst M.Socksaddr) (net.Conn, error) {
	select {
	case d.events <- probeEvent{d.name, TCP, dst.String()}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	conn, server := net.Pipe()
	go func() {
		defer server.Close()
		if _, err := http.ReadRequest(bufio.NewReader(server)); err == nil {
			_, _ = io.WriteString(server, "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
		}
	}()
	return conn, nil
}

func (d probeDialer) DialUDP(ctx context.Context, dst M.Socksaddr) (net.PacketConn, error) {
	select {
	case d.events <- probeEvent{d.name, UDP, dst.String()}:
	case <-ctx.Done():
	}
	return nil, errors.New("fixture drops UDP")
}

func TestEachStrategyRunsItsConfiguredProbes(t *testing.T) {
	for name, build := range map[string]func(ProbeOptions) (Strategy, error){
		"sticky": func(p ProbeOptions) (Strategy, error) {
			return NewSticky(StickyOptions{Probe: p, TTL: time.Minute})
		},
		"lowest_latency": func(p ProbeOptions) (Strategy, error) {
			return NewLowestLatency(LowestLatencyOptions{Probe: p})
		},
		"round_robin": func(p ProbeOptions) (Strategy, error) {
			return NewRoundRobin(RoundRobinOptions{Probe: p, BatchSize: 1})
		},
		"failover": func(p ProbeOptions) (Strategy, error) {
			return NewFailover(FailoverOptions{Probe: p})
		},
	} {
		t.Run(name, func(t *testing.T) {
			options := DefaultProbeOptions()
			options.Interval = 20 * time.Millisecond
			options.Timeout = time.Second
			options.HTTP.URL = "http://probe.test:8080/health"
			options.UDPDNS = "127.0.0.1:15353"
			active, err := build(options)
			if err != nil {
				t.Fatal(err)
			}
			events := make(chan probeEvent, 16)
			node := testNode("before", 1)
			node.Dialer = probeDialer{name: "before", events: events}
			active.UpdateNodes([]outbound.Node{node})
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			go func() {
				defer close(done)
				active.Run(ctx)
			}()
			t.Cleanup(func() {
				cancel()
				select {
				case <-done:
				case <-time.After(time.Second):
					t.Error("strategy probe loop did not stop")
				}
			})
			waitForProbe(t, events, probeEvent{"before", TCP, "probe.test:8080"})
			waitForProbe(t, events, probeEvent{"before", UDP, "127.0.0.1:15353"})
			requireOrder(t, active.Select(Request{Protocol: TCP}), "before")
			waitForProbe(t, events, probeEvent{"before", TCP, "probe.test:8080"})

			replacement := testNode("after", 2)
			replacement.Dialer = probeDialer{name: "after", events: events}
			active.UpdateNodes([]outbound.Node{replacement})
			waitForProbe(t, events, probeEvent{"after", UDP, "127.0.0.1:15353"})
			requireOrder(t, active.Select(Request{Protocol: TCP}), "after")
			requireOrder(t, active.Select(Request{Protocol: UDP}))
		})
	}
}

func waitForProbe(t *testing.T, events <-chan probeEvent, want probeEvent) {
	t.Helper()
	timeout := time.NewTimer(2 * time.Second)
	defer timeout.Stop()
	for {
		select {
		case event := <-events:
			if event == want {
				return
			}
		case <-timeout.C:
			t.Fatalf("did not observe probe %+v", want)
		}
	}
}
