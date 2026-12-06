package service_test

import (
	"bufio"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
)

func startHTTPOrigin(t *testing.T) *httptest.Server {
	t.Helper()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Header.Get("Proxy-Authorization") != "" || req.Header.Get("X-Request-Hop") != "" ||
			req.Header.Get("Authorization") != "Bearer origin-test" {
			http.Error(w, "unexpected forwarded credentials or headers", http.StatusBadRequest)
			return
		}
		w.Header().Set("Proxy-Authenticate", `Basic realm="upstream"`)
		w.Header().Set("Proxy-Authentication-Info", "upstream-only")
		// Keep the nominated hop header on the wire when the upstream request
		// uses Connection: close.
		w.Header().Set("Connection", "close, X-Response-Hop")
		w.Header().Set("X-Response-Hop", "upstream-only")
		w.Header().Set("X-End-To-End", "origin")
		w.WriteHeader(http.StatusCreated)
		_, _ = fmt.Fprintf(w, "%s %s ", req.Method, req.URL.RequestURI())
		_, _ = io.Copy(w, req.Body)
	}))
	t.Cleanup(origin.Close)
	return origin
}

func newHTTPClient(t *testing.T, addr, password string, tlsConfig *tls.Config) *http.Client {
	t.Helper()
	proxy := &url.URL{Scheme: "http", Host: addr, User: url.UserPassword("tester", password)}
	transport := &http.Transport{Proxy: http.ProxyURL(proxy), TLSClientConfig: tlsConfig}
	t.Cleanup(transport.CloseIdleConnections)
	return &http.Client{Transport: transport, Timeout: 3 * time.Second}
}

func rejectSOCKSCredentialsOnHTTP(t *testing.T, addr, target string) {
	t.Helper()
	response, err := newHTTPClient(t, addr, "secret", nil).Get(target)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusProxyAuthRequired || response.Header.Get("Proxy-Authenticate") == "" {
		t.Fatalf("HTTP input accepted SOCKS5 credentials or omitted its auth challenge: %s", response.Status)
	}
}

func exchangeHTTP(t *testing.T, client *http.Client, target, payload string) {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, target+"/content?q=test", strings.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Connection", "X-Request-Hop")
	request.Header.Set("X-Request-Hop", "client-only")
	request.Header.Set("Authorization", "Bearer origin-test")
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil || response.StatusCode != http.StatusCreated || string(body) != "POST /content?q=test "+payload {
		t.Fatalf("HTTP reply = %s, %q, %v", response.Status, body, err)
	}
	if response.Header.Get("X-End-To-End") != "origin" || response.Header.Get("Proxy-Authenticate") != "" ||
		response.Header.Get("Proxy-Authentication-Info") != "" || response.Header.Get("X-Response-Hop") != "" {
		t.Fatalf("unexpected response headers: %v", response.Header)
	}
}

func exchangeHTTPS(t *testing.T, proxy string) {
	t.Helper()
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "TLS origin")
	}))
	t.Cleanup(origin.Close)
	config := origin.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	response, err := newHTTPClient(t, proxy, "http-secret", config).Get(origin.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil || response.StatusCode != http.StatusOK || string(body) != "TLS origin" {
		t.Fatalf("TLS reply = %s, %q, %v", response.Status, body, err)
	}
}

func connectHTTPWithEarlyData(t *testing.T, proxy string, dst M.Socksaddr, payload string) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", proxy, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	auth := base64.StdEncoding.EncodeToString([]byte("tester:http-secret"))
	target := dst.String()
	request := fmt.Appendf(nil, "CONNECT %s HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: Basic %s\r\n\r\n%s", target, target, auth, payload)
	write(t, conn, request)

	reader := bufio.NewReader(conn)
	response, err := http.ReadResponse(reader, &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || response.Header.Get("Content-Length") != "" ||
		len(response.TransferEncoding) != 0 {
		t.Fatalf("CONNECT returned %s, %v", response.Status, response.Header)
	}
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(reader, got); err != nil || string(got) != payload {
		t.Fatalf("buffered CONNECT data = %q, %v", got, err)
	}
	return conn
}

func assertTunnelClosed(t *testing.T, tunnel net.Conn) {
	t.Helper()
	_ = tunnel.SetReadDeadline(time.Now().Add(time.Second))
	var data [1]byte
	_, err := tunnel.Read(data[:])
	var timeout net.Error
	if err == nil || (errors.As(err, &timeout) && timeout.Timeout()) {
		t.Fatalf("CONNECT tunnel stayed open after shutdown: %v", err)
	}
}

func waitForTCPDestination(t *testing.T, peer upstreamFixture, want M.Socksaddr) {
	t.Helper()
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	for {
		select {
		case destination := <-peer.tcpDestination:
			if destination == want {
				return
			}
		case <-timer.C:
			t.Fatalf("expected selected upstream to carry TCP to %v", want)
		}
	}
}
