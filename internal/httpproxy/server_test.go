package httpproxy

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/forward"
	"proxy-selector/internal/outbound"
	"proxy-selector/internal/routing"
	"proxy-selector/internal/strategy"
)

func testRouter(selected strategy.Selection) forward.Router {
	return forward.Router{Select: func(routing.Request) (strategy.Selection, error) { return selected, nil }}
}

type testDialer struct {
	outbound.Dialer
	dial func(M.Socksaddr) (net.Conn, error)
}

func (d testDialer) DialTCP(_ context.Context, dst M.Socksaddr) (net.Conn, error) {
	return d.dial(dst)
}

func TestForwardRequestUsesCandidateFallback(t *testing.T) {
	attempts := make(chan string, 2)
	requests := make(chan *http.Request, 1)
	first := testDialer{dial: func(dst M.Socksaddr) (net.Conn, error) {
		attempts <- "first " + dst.String()
		return nil, errors.New("fixture dial failure")
	}}
	second := testDialer{dial: func(dst M.Socksaddr) (net.Conn, error) {
		attempts <- "second " + dst.String()
		client, server := net.Pipe()
		go func() {
			defer server.Close()
			req, err := http.ReadRequest(bufio.NewReader(server))
			if err != nil {
				return
			}
			requests <- req
			_, _ = io.WriteString(server, "HTTP/1.1 204 No Content\r\nConnec")
			_, _ = io.WriteString(server, "tion: close, X-Origin-Hop\r\nX-Origin-Hop: local\r\n\r\n")
		}()
		return client, nil
	}}
	s := Server{
		Config: DefaultConfig(),
		Router: testRouter(strategy.Selection{
			Candidates: []strategy.Candidate{
				{Node: outbound.Node{Dialer: first}}, {Node: outbound.Node{Dialer: second}},
			},
		}),
	}
	transport := s.transport(t.Context())
	defer transport.CloseIdleConnections()
	response := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://target.test/resource?x=1", nil)
	request.Host = "incorrect.test"
	s.handle(response, request, forwardProxy(transport))
	if response.Code != http.StatusNoContent {
		t.Fatalf("proxy returned %d, want 204", response.Code)
	}
	if hop := response.Header().Get("X-Origin-Hop"); hop != "" {
		t.Fatalf("proxy retained the origin's connection-specific header %q", hop)
	}
	for _, want := range []string{"first target.test:80", "second target.test:80"} {
		select {
		case got := <-attempts:
			if got != want {
				t.Fatalf("attempt = %q, want %q", got, want)
			}
		default:
			t.Fatalf("missing attempt %q", want)
		}
	}
	select {
	case req := <-requests:
		if req.Host != "target.test" || req.RequestURI != "/resource?x=1" {
			t.Fatalf("forwarded Host = %q, request URI = %q", req.Host, req.RequestURI)
		}
	default:
		t.Fatal("no request was sent to the second candidate")
	}
}

func TestHTTPProxyFailureResponses(t *testing.T) {
	s := Server{Config: DefaultConfig(), Router: testRouter(strategy.Selection{})}
	transport := s.transport(t.Context())
	defer transport.CloseIdleConnections()
	proxy := forwardProxy(transport)
	for _, tc := range []struct {
		method, target string
		status         int
	}{
		{http.MethodGet, "http://target.test/", http.StatusBadGateway},
		{http.MethodConnect, "target.test:443", http.StatusBadGateway},
		{http.MethodConnect, "target.test", http.StatusBadRequest},
		{http.MethodGet, "/resource", http.StatusBadRequest},
		{http.MethodGet, "http://target.test:65536/", http.StatusBadRequest},
	} {
		t.Run(tc.method+" "+tc.target, func(t *testing.T) {
			request := httptest.NewRequestWithContext(t.Context(), tc.method, tc.target, nil)
			response := httptest.NewRecorder()
			s.handle(response, request, proxy)
			if response.Code != tc.status {
				t.Fatalf("response %d, want %d", response.Code, tc.status)
			}
		})
	}
}

func TestOriginAuthorizationDoesNotAuthenticateToProxy(t *testing.T) {
	s := Server{Config: Config{Username: "name", Password: "password"}}
	request := httptest.NewRequest(http.MethodGet, "http://target.test/", nil)
	request.SetBasicAuth("name", "password")
	response := httptest.NewRecorder()
	s.handle(response, request, nil)
	if response.Code != http.StatusProxyAuthRequired || response.Header().Get("Proxy-Authenticate") == "" {
		t.Fatalf("expected proxy auth challenge, got %d %v", response.Code, response.Header())
	}
}
