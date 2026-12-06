package service

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"proxy-selector/internal/config"
)

type fixtureEndpoint struct {
	address *net.TCPAddr
	serve   func(context.Context) error
	closed  bool
}

func (e *fixtureEndpoint) Addr() net.Addr                  { return e.address }
func (e *fixtureEndpoint) Serve(ctx context.Context) error { return e.serve(ctx) }
func (e *fixtureEndpoint) Close() error {
	e.closed = true
	return nil
}

func TestInputServeFailureStopsSibling(t *testing.T) {
	started := make(chan struct{})
	want := errors.New("fixture listener failure")
	socks := &fixtureEndpoint{
		address: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1080},
		serve: func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			return nil
		},
	}
	http := &fixtureEndpoint{
		address: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 8080},
		serve: func(context.Context) error {
			<-started
			return want
		},
	}
	s := Service{
		outputs: newOutputGraph(t.TempDir(), []config.Output{{Type: config.OutputDirect}}, []int{0}),
		inputs: []boundInput{
			{protocol: "socks5", endpoint: socks},
			{group: 1, protocol: "http", endpoint: http},
		},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	err := s.Serve(ctx)
	if !errors.Is(err, want) || !strings.Contains(err.Error(), "serve http on 127.0.0.1:8080") {
		t.Fatalf("serve error = %v, want the failed input and its cause", err)
	}
	if ctx.Err() != nil || !socks.closed || !http.closed {
		t.Fatal("sibling did not shut down before the parent context expired")
	}
}
