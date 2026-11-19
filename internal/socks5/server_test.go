package socks5

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/outbound"
	"proxy-selector/internal/strategy"
)

type fixedStrategy struct {
	strategy.Strategy
	selection strategy.Selection
}

func (s fixedStrategy) Select(strategy.Request) strategy.Selection {
	return s.selection
}

type tcpDialer struct {
	outbound.Dialer
	dial func() (net.Conn, error)
}

func (d tcpDialer) DialTCP(context.Context, M.Socksaddr) (net.Conn, error) {
	return d.dial()
}

func TestConnectRetriesInCandidateOrderBeforeReply(t *testing.T) {
	var tried []int
	upstream, peer := net.Pipe()
	defer peer.Close()
	defer upstream.Close()
	succeeded := make(chan strategy.Candidate, 1)
	server := Server{Strategy: fixedStrategy{selection: strategy.Selection{
		Candidates: []strategy.Candidate{
			{Node: outbound.Node{Dialer: tcpDialer{dial: func() (net.Conn, error) {
				tried = append(tried, 1)
				return nil, errors.New("first node unavailable")
			}}}},
			{Node: outbound.Node{Dialer: tcpDialer{dial: func() (net.Conn, error) {
				tried = append(tried, 2)
				return upstream, nil
			}}}},
		},
		OnSuccess: func(node strategy.Candidate) { succeeded <- node },
	}}}

	checkConnectReply(t, &server, replySuccess)
	select {
	case <-succeeded:
	default:
		t.Fatal("successful fallback did not notify the strategy")
	}
	if !slices.Equal(tried, []int{1, 2}) {
		t.Fatalf("attempt order = %v", tried)
	}
}

func TestConnectReturnsFailureWithoutCandidates(t *testing.T) {
	checkConnectReply(t, &Server{Strategy: fixedStrategy{}}, replyFailure)
}

func checkConnectReply(t *testing.T, server *Server, expected byte) {
	t.Helper()
	client, conn := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer conn.Close()
		_ = server.handle(t.Context(), conn)
	}()
	defer func() {
		_ = client.Close()
		<-done
	}()
	_ = client.SetDeadline(time.Now().Add(time.Second))
	if _, err := client.Write([]byte{5, 1, 0}); err != nil {
		t.Fatal(err)
	}
	var greeting [2]byte
	if _, err := io.ReadFull(client, greeting[:]); err != nil || greeting != [2]byte{5, 0} {
		t.Fatalf("method reply = %v, %v", greeting, err)
	}
	request := bytes.NewBuffer([]byte{5, 1, 0})
	if err := M.SocksaddrSerializer.WriteAddrPort(request, M.ParseSocksaddr("example.com:80")); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Write(request.Bytes()); err != nil {
		t.Fatal(err)
	}
	var reply [10]byte
	if _, err := io.ReadFull(client, reply[:]); err != nil || reply[0] != 5 || reply[1] != expected {
		t.Fatalf("SOCKS5 reply = %x, %v, want %02x", reply, err, expected)
	}
}
