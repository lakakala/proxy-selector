package service

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"proxy-selector/internal/cache"
	"proxy-selector/internal/config"
	"proxy-selector/internal/outbound"
	"proxy-selector/internal/strategy"
	"proxy-selector/internal/subscription"
)

type outputReply struct {
	status  int
	body    string
	entered chan struct{}
	release <-chan struct{}
	once    sync.Once
}

func (reply *outputReply) serve(w http.ResponseWriter, request *http.Request) {
	if reply.entered != nil {
		reply.once.Do(func() { close(reply.entered) })
	}
	if reply.release != nil {
		select {
		case <-reply.release:
		case <-request.Context().Done():
			return
		}
	}
	w.WriteHeader(reply.status)
	_, _ = io.WriteString(w, reply.body)
}

type observingStrategy struct {
	strategy.Stage
	names   atomic.Value
	updates atomic.Int32
}

func (*observingStrategy) Run(ctx context.Context, _ ...func()) { <-ctx.Done() }

func (active *observingStrategy) UpdateNodes(nodes []outbound.Node) {
	names := make([]string, 0, len(nodes))
	for _, node := range nodes {
		names = append(names, node.Config.Name)
	}
	active.updates.Add(1)
	active.names.Store(names)
}

func TestMultipleOutputsRefreshIndependently(t *testing.T) {
	aEntered, bEntered := make(chan struct{}), make(chan struct{})
	var a, b atomic.Pointer[outputReply]
	a.Store(&outputReply{status: http.StatusServiceUnavailable, entered: aEntered, release: bEntered})
	b.Store(&outputReply{
		status: http.StatusOK, entered: bEntered, release: aEntered,
		body: "socks5://fixed.example.test:1080#duplicate\nss://aes-256-gcm:test@b.example.test:443#old-b",
	})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.URL.Query().Get("feed") == "a" {
			a.Load().serve(w, request)
		} else {
			b.Load().serve(w, request)
		}
	}))
	t.Cleanup(server.Close)

	linkA, linkB := server.URL+"/nodes?feed=a", server.URL+"/nodes?feed=b"
	cfg, err := config.Parse(fmt.Appendf(nil, `
data: %q
outputs:
  - type: url
    options: {url: %q, refresh: 20ms}
  - type: socks5
    options: {server: 'FIXED.example.test:1080', name: fixed}
  - type: url
    options: {url: %q, refresh: 35ms}
`, t.TempDir(), linkA, linkB))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	indices := cfg.Outputs[cfg.InputGroups[0].Routers.OutputIndices()[0]].References
	pool, err := loadOutputs(ctx, cfg.DataDir, cfg.Outputs, indices)
	if err != nil {
		t.Fatal(err)
	}
	active := &observingStrategy{}
	active.UpdateNodes(pool.merged(indices))
	if got := active.names.Load().([]string); !slices.Equal(got, []string{"fixed", "old-b"}) {
		t.Fatalf("initial pool = %v", got)
	}
	assertCached := func(link, want string) {
		t.Helper()
		body, err := os.ReadFile(filepath.Join(cfg.DataDir, "subscriptions", cache.Key(link)+".txt"))
		if err != nil || string(body) != want {
			t.Fatalf("subscription cache = %q, %v, want %q", body, err, want)
		}
	}
	assertCached(linkB, b.Load().body)

	bBlocked, continueB := make(chan struct{}), make(chan struct{})
	b.Store(&outputReply{
		status: http.StatusOK, entered: bBlocked, release: continueB,
		body: "ss://aes-256-gcm:test@b.example.test:443#new-b",
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		pool.refresh(ctx, func(update outputUpdate) {
			pool.snapshots[update.index] = update.nodes
			active.UpdateNodes(pool.merged(indices))
		})
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	select {
	case <-bBlocked:
	case <-ctx.Done():
		t.Fatal("second URL did not begin its refresh")
	}

	a.Store(&outputReply{
		status: http.StatusOK,
		body:   "socks5://fixed.example.test:1080#first-source\nsocks5://a.example.test:1080#a",
	})
	waitForOutputNames(t, ctx, active, "first-source", "a", "old-b")

	emptyEntered, serveEmpty := make(chan struct{}), make(chan struct{})
	a.Store(&outputReply{
		status: http.StatusOK, body: "# empty refresh", entered: emptyEntered, release: serveEmpty,
	})
	select {
	case <-emptyEntered:
	case <-ctx.Done():
		t.Fatal("first URL did not fetch its empty response")
	}
	nextA, continueA := make(chan struct{}), make(chan struct{})
	a.Store(&outputReply{
		status: http.StatusOK, body: "socks5://a.example.test:1080#a", entered: nextA, release: continueA,
	})
	close(serveEmpty)
	// The next request starts only after the worker processes the empty feed.
	select {
	case <-nextA:
	case <-ctx.Done():
		t.Fatal("first URL did not retry after its empty response")
	}
	assertCached(linkA, "socks5://fixed.example.test:1080#first-source\nsocks5://a.example.test:1080#a")
	assertCached(linkB, "socks5://fixed.example.test:1080#duplicate\nss://aes-256-gcm:test@b.example.test:443#old-b")
	close(continueB)
	waitForOutputNames(t, ctx, active, "first-source", "a", "new-b")
	close(continueA)
	waitForOutputNames(t, ctx, active, "a", "fixed", "new-b")
}

func waitForOutputNames(t *testing.T, ctx context.Context, active *observingStrategy, expected ...string) {
	t.Helper()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		names, ready := active.names.Load().([]string)
		if ready && slices.Equal(names, expected) {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("merged pool = %v, want %v", names, expected)
		case <-ticker.C:
		}
	}
}

func TestNoOutputNodesFailsStartup(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(server.Close)
	s := Service{outputs: newOutputGraph(t.TempDir(), []config.Output{
		{Subscription: subscription.Config{URL: server.URL + "/missing", Refresh: time.Hour}},
		{Subscription: subscription.Config{URL: server.URL + "/also-missing", Refresh: time.Hour}},
		{Node: subscription.Node{Type: subscription.TypeSOCKS5, Host: "127.0.0.1", Port: 1081}},
		{References: []int{0, 1}},
	}, []int{3})}
	if err := s.Serve(t.Context()); err == nil || err.Error() != "load initial proxy outputs: no usable nodes from any output" {
		t.Fatalf("initial output load error = %v", err)
	}
}

func TestVirtualOutputsShareSourcesAndRecoverAfterRefresh(t *testing.T) {
	var sharedFetches, unusedFetches atomic.Int32
	var recovered atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/shared":
			sharedFetches.Add(1)
			_, _ = io.WriteString(w, "socks5://fixed.example.test:1080#shared")
		case "/recovering":
			if !recovered.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_, _ = io.WriteString(w, "socks5://fixed.example.test:1080#preferred\nsocks5://recovered.example.test:1080#recovered")
		default:
			unusedFetches.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	t.Cleanup(server.Close)
	cfg, err := config.Parse(fmt.Appendf(nil, `
data: %q
outputs:
  - key: shared
    type: url
    options: {url: %q, refresh: 1h}
  - key: recovering
    type: url
    options: {url: %q, refresh: 20ms}
  - key: unused
    type: url
    options: {url: %q, refresh: 20ms}
  - {key: shared-only, type: virtual, options: {output_key: [shared]}, selection: {strategy: failover}}
  - {key: combined, type: virtual, options: {output_key: [recovering, shared-only]}, selection: {strategy: failover}}
  - {key: recovering-only, type: virtual, options: {output_key: [recovering]}, selection: {strategy: failover}}
input_groups:
  - inputs: [{type: http}]
    routers: [{type: all, output_key: shared-only}]
  - inputs: [{type: http}]
    routers: [{type: all, output_key: combined}]
  - inputs: [{type: http}]
    routers: [{type: all, output_key: recovering-only}]
`, t.TempDir(), server.URL+"/shared", server.URL+"/recovering", server.URL+"/unused"))
	if err != nil {
		t.Fatal(err)
	}
	var roots []int
	var observed []*observingStrategy
	for _, group := range cfg.InputGroups {
		index := group.Routers.OutputIndices()[0]
		roots = append(roots, index)
		active := &observingStrategy{}
		observed = append(observed, active)
		cfg.Outputs[index].Selection.Stage = active
	}
	s := Service{outputs: newOutputGraph(cfg.DataDir, cfg.Outputs, roots)}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	done := make(chan error, 1)
	go func() { done <- s.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	waitForOutputNames(t, ctx, observed[0], "shared")
	waitForOutputNames(t, ctx, observed[1], "shared")
	waitForOutputNames(t, ctx, observed[2])

	recovered.Store(true)
	waitForOutputNames(t, ctx, observed[1], "preferred", "recovered")
	waitForOutputNames(t, ctx, observed[2], "preferred", "recovered")
	if got := observed[0].updates.Load(); got != 1 {
		t.Fatalf("output using only the shared source received %d snapshots, want one", got)
	}
	if got := sharedFetches.Load(); got != 1 {
		t.Errorf("shared output was fetched %d times, want one", got)
	}
	if got := unusedFetches.Load(); got != 0 {
		t.Errorf("unused output was fetched %d times", got)
	}
}
