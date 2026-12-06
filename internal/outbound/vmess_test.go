package outbound

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sagernet/sing-vmess"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"golang.org/x/net/websocket"

	"proxy-selector/internal/subscription"
)

func TestVMessTCPAndWebSocketWithTLS(t *testing.T) {
	const id = "00000000-0000-4000-8000-000000000001"
	peer := vmess.NewService[string](vmessEcho{})
	if err := peer.UpdateUsers([]string{"fixture"}, []string{id}, []int{0}); err != nil {
		t.Fatal(err)
	}
	handle := func(conn net.Conn) {
		defer conn.Close()
		stop := context.AfterFunc(t.Context(), func() { _ = conn.Close() })
		defer stop()
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
		_ = peer.NewConnection(t.Context(), conn, M.Socksaddr{}, nil)
	}
	handler := websocket.Server{Handler: func(conn *websocket.Conn) {
		conn.PayloadType = websocket.BinaryFrame
		handle(conn)
	}}
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != "edge.example.test" || r.URL.Path != "/vmess" || r.URL.RawQuery != "fixture=1" {
			http.Error(w, "unexpected WebSocket request", http.StatusBadRequest)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(origin.Close)
	roots := x509.NewCertPool()
	roots.AddCert(origin.Certificate())

	t.Run("tcp", func(t *testing.T) {
		listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: origin.TLS.Certificates})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = listener.Close() })
		go func() {
			for {
				conn, err := listener.Accept()
				if err != nil {
					return
				}
				go handle(conn)
			}
		}()
		exerciseVMessTLS(t, subscription.VMessOptions{Server: listener.Addr().String(), UUID: id, TLS: true}, roots)
	})

	t.Run("ws", func(t *testing.T) {
		exerciseVMessTLS(t, subscription.VMessOptions{
			Server: strings.TrimPrefix(origin.URL, "https://"), UUID: id, TLS: true,
			Transport: "ws", WSHost: "edge.example.test", WSPath: "/vmess?fixture=1",
		}, roots)
	})
}

func exerciseVMessTLS(t *testing.T, options subscription.VMessOptions, roots *x509.CertPool) {
	t.Helper()
	config, err := options.Node()
	if err != nil {
		t.Fatal(err)
	}
	node, err := New(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	dialer := node.Dialer.(proxyDialer)
	dialer.client.(*vmessDialer).tlsConfig.RootCAs = roots
	dst := M.ParseSocksaddr("target.example.test:9000")

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	stream, err := dialer.DialTCP(ctx, dst)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	_ = stream.SetDeadline(time.Now().Add(time.Second))
	payload := []byte("VMess over TLS")
	if n, err := stream.Write(payload); err != nil || n != len(payload) {
		t.Fatalf("TCP write = %d, %v", n, err)
	}
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(stream, got); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("TCP response = %q, %v", got, err)
	}

	ctx, cancel = context.WithTimeout(t.Context(), time.Second)
	packets, err := dialer.DialUDP(ctx, dst)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	defer packets.Close()
	_ = packets.SetDeadline(time.Now().Add(time.Second))
	if n, err := packets.WriteTo(make([]byte, vmess.WriteChunkSize+1), dst); err == nil || n != 0 {
		t.Fatalf("oversized UDP write = %d, %v", n, err)
	}
	if n, err := packets.WriteTo(payload, dst); err != nil || n != len(payload) {
		t.Fatalf("UDP write = %d, %v", n, err)
	}
	n, source, err := packets.ReadFrom(got)
	if err != nil || n != len(payload) || M.SocksaddrFromNet(source) != dst || !bytes.Equal(got, payload) {
		t.Fatalf("UDP response = %q, %v, %v", got, source, err)
	}
}

type vmessEcho struct{}

func (vmessEcho) NewConnectionEx(_ context.Context, conn net.Conn, _, _ M.Socksaddr, _ N.CloseHandlerFunc) {
	_, _ = io.Copy(conn, conn)
}

func (vmessEcho) NewPacketConnectionEx(_ context.Context, conn N.PacketConn, _, _ M.Socksaddr, _ N.CloseHandlerFunc) {
	data := make([]byte, 65536)
	for {
		packet := buf.With(data)
		dst, err := conn.ReadPacket(packet)
		if err != nil {
			return
		}
		if _, err := bufio.WritePacketBuffer(conn, packet, dst); err != nil {
			return
		}
	}
}
