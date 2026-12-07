package tcpforward

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/forward"
	"proxy-selector/internal/outbound"
	"proxy-selector/internal/routing"
	"proxy-selector/internal/strategy"
)

type tcpDialer struct {
	outbound.Dialer
	dial func(context.Context, M.Socksaddr) (net.Conn, error)
}

func (d tcpDialer) DialTCP(ctx context.Context, dst M.Socksaddr) (net.Conn, error) {
	return d.dial(ctx, dst)
}

func startServer(t *testing.T, cfg Config, router forward.Router) (string, context.CancelFunc, <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	endpoint, err := cfg.Bind(ctx, router)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	var serveErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		serveErr = endpoint.Serve(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		_ = endpoint.Close()
		select {
		case <-done:
			if serveErr != nil {
				t.Errorf("serve tcp_forward: %v", serveErr)
			}
		case <-time.After(2 * time.Second):
			t.Error("tcp_forward server did not exit after cancellation")
		}
	})
	return endpoint.Addr().String(), cancel, done
}

func TestConfigValidateAndTargetAddress(t *testing.T) {
	validCases := []struct {
		name   string
		cfg    Config
		expect M.Socksaddr
	}{
		{
			name:   "ipv4",
			cfg:    Config{Listen: "127.0.0.1:2222", Target: "192.0.2.10:22"},
			expect: M.SocksaddrFrom(netip.MustParseAddr("192.0.2.10"), 22),
		},
		{
			name:   "ipv6",
			cfg:    Config{Listen: "[::]:4443", Target: "[2001:db8::10]:443"},
			expect: M.SocksaddrFrom(netip.MustParseAddr("2001:db8::10"), 443),
		},
		{
			name:   "ipv4_mapped_ipv6_unmapped",
			cfg:    Config{Listen: "127.0.0.1:0", Target: "[::ffff:192.0.2.20]:8080"},
			expect: M.SocksaddrFrom(netip.MustParseAddr("192.0.2.20"), 8080),
		},
		{
			name:   "domain_lowercased",
			cfg:    Config{Listen: ":8443", Target: "DB.Example.COM:5432"},
			expect: M.Socksaddr{Fqdn: "db.example.com", Port: 5432},
		},
	}
	for _, tc := range validCases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.cfg.Validate(); err != nil {
				t.Fatalf("Validate() = %v", err)
			}
			got, err := tc.cfg.targetAddress()
			if err != nil {
				t.Fatalf("targetAddress() = %v", err)
			}
			if got != tc.expect {
				t.Fatalf("targetAddress() = %+v, want %+v", got, tc.expect)
			}
			if tc.cfg.ListenAddress() != tc.cfg.Listen {
				t.Fatalf("ListenAddress() = %q, want %q", tc.cfg.ListenAddress(), tc.cfg.Listen)
			}
		})
	}

	longDomain := strings.Repeat("a", 256) + ":443"
	invalidCases := []struct {
		name    string
		cfg     Config
		wantErr string
	}{
		{"missing_listen", Config{Target: "example.com:443"}, "tcp_forward.listen"},
		{"invalid_listen_port", Config{Listen: "127.0.0.1:bogus", Target: "example.com:443"}, "numeric port"},
		{"missing_target", Config{Listen: "127.0.0.1:2222"}, "tcp_forward.target"},
		{"target_without_port", Config{Listen: "127.0.0.1:2222", Target: "example.com"}, "tcp_forward.target"},
		{"target_zero_port", Config{Listen: "127.0.0.1:2222", Target: "example.com:0"}, "nonzero numeric port"},
		{"target_overflow_port", Config{Listen: "127.0.0.1:2222", Target: "example.com:65536"}, "nonzero numeric port"},
		{"target_empty_host", Config{Listen: "127.0.0.1:2222", Target: ":443"}, "valid host"},
		{"target_dots_only", Config{Listen: "127.0.0.1:2222", Target: "..:443"}, "valid host"},
		{"target_whitespace", Config{Listen: "127.0.0.1:2222", Target: "example.com :443"}, "valid host"},
		{"target_url_like", Config{Listen: "127.0.0.1:2222", Target: "http://example.com:443"}, "tcp_forward.target"},
		{"target_unspecified_v4", Config{Listen: "127.0.0.1:2222", Target: "0.0.0.0:443"}, "concrete host"},
		{"target_unspecified_v6", Config{Listen: "127.0.0.1:2222", Target: "[::]:443"}, "concrete host"},
		{"target_zoned_v6", Config{Listen: "127.0.0.1:2222", Target: "[fe80::1%eth0]:443"}, "zone"},
		{"target_too_long", Config{Listen: "127.0.0.1:2222", Target: longDomain}, "255 bytes"},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.cfg.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Validate() = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestBindRejectsInvalidConfig(t *testing.T) {
	_, err := (Config{Listen: "127.0.0.1:0", Target: "example.com:0"}).Bind(t.Context(), forward.Router{})
	if err == nil || !strings.Contains(err.Error(), "nonzero numeric port") {
		t.Fatalf("Bind() error = %v", err)
	}
}

func TestForwardRelaysBidirectionalAndEarlyData(t *testing.T) {
	requests := make(chan routing.Request, 1)
	dials := make(chan M.Socksaddr, 1)
	dialGate := make(chan struct{})
	upstream, peer := net.Pipe()
	defer upstream.Close()
	defer peer.Close()

	echoDone := make(chan struct{})
	go func() {
		defer close(echoDone)
		_, _ = io.Copy(peer, peer)
	}()
	t.Cleanup(func() {
		_ = peer.Close()
		<-echoDone
	})

	router := forward.Router{Select: func(req routing.Request) (strategy.Selection, error) {
		requests <- req
		return strategy.Selection{Candidates: []strategy.Candidate{{
			Node: outbound.Node{Dialer: tcpDialer{dial: func(ctx context.Context, dst M.Socksaddr) (net.Conn, error) {
				dials <- dst
				select {
				case <-dialGate:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return upstream, nil
			}}},
		}}}, nil
	}}

	addr, _, _ := startServer(t, Config{Listen: "127.0.0.1:0", Target: "Service.Example.Test:8443"}, router)
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}

	const payload = "early client request before upstream connected"
	if _, err := io.WriteString(conn, payload); err != nil {
		t.Fatal(err)
	}
	close(dialGate)

	reply := make([]byte, len(payload))
	if _, err := io.ReadFull(conn, reply); err != nil || string(reply) != payload {
		t.Fatalf("reply = %q, err = %v", reply, err)
	}

	wantDst := M.Socksaddr{Fqdn: "service.example.test", Port: 8443}
	if req := <-requests; req.Protocol != strategy.TCP || req.Destination != wantDst {
		t.Fatalf("routing request = %+v, want TCP to %+v", req, wantDst)
	}
	if dst := <-dials; dst != wantDst {
		t.Fatalf("dial destination = %+v, want %+v", dst, wantDst)
	}
}

func TestForwardSupportsServerFirstBanner(t *testing.T) {
	upstream, peer := net.Pipe()
	defer upstream.Close()
	defer peer.Close()

	const banner = "SSH-2.0-TestServer\r\n"
	go func() {
		_, _ = io.WriteString(peer, banner)
	}()

	router := forward.Router{Select: func(routing.Request) (strategy.Selection, error) {
		return strategy.Selection{Candidates: []strategy.Candidate{{
			Node: outbound.Node{Dialer: tcpDialer{dial: func(context.Context, M.Socksaddr) (net.Conn, error) {
				return upstream, nil
			}}},
		}}}, nil
	}}

	addr, _, _ := startServer(t, Config{Listen: "127.0.0.1:0", Target: "192.0.2.10:22"}, router)
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}

	got := make([]byte, len(banner))
	if _, err := io.ReadFull(conn, got); err != nil || string(got) != banner {
		t.Fatalf("banner = %q, err = %v", got, err)
	}
}

func TestForwardRetriesCandidatesInOrder(t *testing.T) {
	var tried []int
	var failures atomic.Int32
	succeeded := make(chan strategy.Candidate, 1)

	upstream, peer := net.Pipe()
	defer upstream.Close()
	defer peer.Close()
	go func() { _, _ = io.Copy(peer, peer) }()

	router := forward.Router{Select: func(routing.Request) (strategy.Selection, error) {
		return strategy.Selection{
			Candidates: []strategy.Candidate{
				{Node: outbound.Node{Dialer: tcpDialer{dial: func(context.Context, M.Socksaddr) (net.Conn, error) {
					tried = append(tried, 1)
					return nil, errors.New("first candidate failed")
				}}}},
				{Node: outbound.Node{Dialer: tcpDialer{dial: func(context.Context, M.Socksaddr) (net.Conn, error) {
					tried = append(tried, 2)
					return upstream, nil
				}}}},
			},
			OnFailure: func(strategy.Candidate) { failures.Add(1) },
			OnSuccess: func(c strategy.Candidate) { succeeded <- c },
		}, nil
	}}

	addr, _, _ := startServer(t, Config{Listen: "127.0.0.1:0", Target: "192.0.2.11:80"}, router)
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

	if _, err := io.WriteString(conn, "ping"); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4)
	if _, err := io.ReadFull(conn, buf); err != nil || string(buf) != "ping" {
		t.Fatalf("echo = %q, err = %v", buf, err)
	}
	select {
	case <-succeeded:
	case <-time.After(time.Second):
		t.Fatal("OnSuccess was not notified")
	}
	if failures.Load() != 1 || !slices.Equal(tried, []int{1, 2}) {
		t.Fatalf("failures = %d, tried = %v", failures.Load(), tried)
	}
}

func TestForwardBlackholeAndDialFailureCloseClient(t *testing.T) {
	t.Run("blackhole", func(t *testing.T) {
		router := forward.Router{Select: func(routing.Request) (strategy.Selection, error) {
			return strategy.Selection{}, forward.ErrBlackhole
		}}
		addr, _, _ := startServer(t, Config{Listen: "127.0.0.1:0", Target: "192.0.2.12:80"}, router)
		assertClosesImmediately(t, addr)
	})
	t.Run("all_candidates_fail", func(t *testing.T) {
		router := forward.Router{Select: func(routing.Request) (strategy.Selection, error) {
			return strategy.Selection{Candidates: []strategy.Candidate{{
				Node: outbound.Node{Dialer: tcpDialer{dial: func(context.Context, M.Socksaddr) (net.Conn, error) {
					return nil, errors.New("unreachable")
				}}},
			}}}, nil
		}}
		addr, _, _ := startServer(t, Config{Listen: "127.0.0.1:0", Target: "192.0.2.13:80"}, router)
		assertClosesImmediately(t, addr)
	})
}

func TestForwardHalfCloseDrainsResponse(t *testing.T) {
	targetListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer targetListener.Close()

	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		conn, err := targetListener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		req, err := io.ReadAll(conn)
		if err != nil {
			return
		}
		_, _ = io.WriteString(conn, "resp:"+string(req))
	}()

	router := forward.Router{Select: func(routing.Request) (strategy.Selection, error) {
		return strategy.Selection{Candidates: []strategy.Candidate{{
			Node: outbound.Node{Dialer: tcpDialer{dial: func(ctx context.Context, dst M.Socksaddr) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "tcp", dst.String())
			}}},
		}}}, nil
	}}

	addr, _, _ := startServer(t, Config{Listen: "127.0.0.1:0", Target: targetListener.Addr().String()}, router)
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

	if _, err := io.WriteString(conn, "hello"); err != nil {
		t.Fatal(err)
	}
	if err := conn.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	reply, err := io.ReadAll(conn)
	if err != nil || string(reply) != "resp:hello" {
		t.Fatalf("half-close reply = %q, err = %v", reply, err)
	}
	<-serverDone
}

func TestServeShutdownClosesActiveConnections(t *testing.T) {
	upstream, peer := net.Pipe()
	defer upstream.Close()
	defer peer.Close()
	connected := make(chan struct{})

	router := forward.Router{Select: func(routing.Request) (strategy.Selection, error) {
		return strategy.Selection{Candidates: []strategy.Candidate{{
			Node: outbound.Node{Dialer: tcpDialer{dial: func(context.Context, M.Socksaddr) (net.Conn, error) {
				close(connected)
				return upstream, nil
			}}},
		}}}, nil
	}}

	addr, cancel, done := startServer(t, Config{Listen: "127.0.0.1:0", Target: "192.0.2.14:80"}, router)
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	<-connected

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Serve() did not return after cancellation")
	}

	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	var buf [1]byte
	if n, err := conn.Read(buf[:]); n != 0 || err == nil {
		t.Fatalf("active connection read after shutdown = %d, %v", n, err)
	}
}

func assertClosesImmediately(t *testing.T, addr string) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	var buf [1]byte
	n, err := conn.Read(buf[:])
	var netErr net.Error
	if n != 0 || err == nil || (errors.As(err, &netErr) && netErr.Timeout()) {
		t.Fatalf("read = %d, %v, want immediate closure", n, err)
	}
}
