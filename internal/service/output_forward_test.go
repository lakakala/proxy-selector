package service_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sagernet/sing-vmess"
	M "github.com/sagernet/sing/common/metadata"
	"golang.org/x/net/websocket"

	"proxy-selector/internal/forward"
	"proxy-selector/internal/outbound"
	"proxy-selector/internal/routing"
	"proxy-selector/internal/socks5"
	"proxy-selector/internal/strategy"
)

func TestStaticOutputsThroughBothInputs(t *testing.T) {
	for _, transport := range []string{"socks5", "vmess-tcp", "vmess-ws"} {
		t.Run(transport, func(t *testing.T) {
			var output string
			switch transport {
			case "socks5":
				output = startSOCKS5Output(t)
			case "vmess-tcp":
				output = startVMessOutput(t, false)
			case "vmess-ws":
				output = startVMessOutput(t, true)
			}
			dns := startUDP(t, true, true)
			udp := startUDP(t, false, true)
			tcp := listenTCP(t)
			accept(t, tcp, func(conn net.Conn) { _, _ = io.Copy(conn, conn) })

			addresses, active, _ := startSelectorWithOutputs(t, output, dns.addr, mixedInputs)
			waitForRoute(t, active, strategy.TCP, "selected")
			waitForRoute(t, active, strategy.UDP, "selected")
			socksAddr := addresses[0].String()
			dst := M.Socksaddr{Fqdn: "localhost", Port: uint16(tcp.Addr().(*net.TCPAddr).Port)}
			exchangeTCP(t, connectThrough(t, socksAddr, dst), "upstream TCP")
			_, socket, _ := associate(t, socksAddr)
			exchangeUDP(t, socket, udp.addr, "upstream UDP")

			origin := startHTTPOrigin(t)
			client := newHTTPClient(t, addresses[1].String(), "http-secret", nil)
			exchangeHTTP(t, client, origin.URL, "upstream HTTP")
		})
	}
}

func TestVMessWebSocketPreservesResponseAfterClientHalfClose(t *testing.T) {
	output := startVMessOutput(t, true)
	dns := startUDP(t, true, true)
	server := listenTCP(t)
	accept(t, server, func(conn net.Conn) {
		req := make([]byte, 4)
		if _, err := io.ReadFull(conn, req); err != nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
		_, _ = io.WriteString(conn, "response after half-close")
	})

	addresses, active, _ := startSelectorWithOutputs(t, output, dns.addr, legacyInput)
	waitForRoute(t, active, strategy.TCP, "selected")
	dst := M.SocksaddrFromNet(server.Addr()).Unwrap()
	conn := connectThrough(t, addresses[0].String(), dst)
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	write(t, conn, []byte("ping"))
	if err := conn.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(conn)
	if err != nil || string(got) != "response after half-close" {
		t.Fatalf("half-closed VMess WS response = %q, %v", got, err)
	}
}

func directFixtureRoute(routing.Request) (strategy.Selection, error) {
	return strategy.Selection{Candidates: []strategy.Candidate{{Node: outbound.NewDirect()}}}, nil
}

func startSOCKS5Output(t *testing.T) string {
	t.Helper()
	config := socks5.DefaultConfig()
	config.Username, config.Password = "upstream", "relay:secret"
	endpoint := startSOCKS5Relay(t, config, directFixtureRoute)
	return fmt.Sprintf(`outputs:
  - type: socks5
    options:
      name: selected
      server: %q
      username: %q
      password: %q
`, endpoint, config.Username, config.Password)
}

func startSOCKS5Relay(t *testing.T, config socks5.Config, selectOutput func(routing.Request) (strategy.Selection, error)) string {
	t.Helper()
	listener := listenTCP(t)
	upstream := socks5.Server{Config: config, Router: forward.Router{Select: selectOutput}}
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(t.Context())
	go func() { done <- upstream.Serve(ctx, listener) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(2 * time.Second):
			t.Error("SOCKS5 fixture did not stop")
		}
	})
	return listener.Addr().String()
}

const testVMessID = "00000000-0000-4000-8000-000000000001"

func startVMessOutput(t *testing.T, websocketTransport bool) string {
	t.Helper()
	endpoint, options := startVMessRelay(t, websocketTransport)
	return fmt.Sprintf(`outputs:
  - type: vmess
    options:
      name: selected
      server: %q
      uuid: %q
%s`, endpoint, testVMessID, options)
}

func startVMessRelay(t *testing.T, websocketTransport bool) (endpoint, options string) {
	t.Helper()
	peer := vmess.NewService[string](&upstreamHandler{})
	if err := peer.UpdateUsers([]string{"fixture"}, []string{testVMessID}, []int{0}); err != nil {
		t.Fatal(err)
	}
	handle := func(conn net.Conn) {
		_ = peer.NewConnection(t.Context(), conn, M.Socksaddr{}, nil)
	}
	if websocketTransport {
		handler := websocket.Server{Handler: func(conn *websocket.Conn) {
			conn.PayloadType = websocket.BinaryFrame
			handle(conn)
		}}
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.Host != "edge.example.test" || req.URL.Path != "/vmess" {
				http.Error(w, "unexpected WebSocket endpoint", http.StatusBadRequest)
				return
			}
			handler.ServeHTTP(w, req)
		}))
		t.Cleanup(origin.Close)
		endpoint = strings.TrimPrefix(origin.URL, "http://")
		options = "      transport: ws\n      ws_host: edge.example.test\n      ws_path: /vmess\n"
	} else {
		listener := listenTCP(t)
		accept(t, listener, handle)
		endpoint = listener.Addr().String()
	}
	return endpoint, options
}
