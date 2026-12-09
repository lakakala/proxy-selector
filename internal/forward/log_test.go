package forward

import (
	"context"
	"errors"
	"iter"
	"log/slog"
	"net"
	"net/netip"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing/common"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"proxy-selector/internal/outbound"
	"proxy-selector/internal/routing"
	"proxy-selector/internal/strategy"
	"proxy-selector/internal/subscription"
)

type capturedRecord struct {
	Level slog.Level
	Msg   string
	Attrs map[string]any
}

type captureHandler struct {
	level   slog.Level
	mu      sync.Mutex
	records []capturedRecord
}

func (h *captureHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= h.level
}

func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]any, r.NumAttrs())
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		return true
	})
	h.mu.Lock()
	h.records = append(h.records, capturedRecord{
		Level: r.Level,
		Msg:   r.Message,
		Attrs: attrs,
	})
	h.mu.Unlock()
	return nil
}

func (h *captureHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *captureHandler) WithGroup(string) slog.Handler      { return h }

func (h *captureHandler) snapshot() []capturedRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.records)
}

func installCaptureLogger(t *testing.T, level slog.Level) *captureHandler {
	t.Helper()
	h := &captureHandler{level: level}
	orig := slog.Default()
	slog.SetDefault(slog.New(h))
	t.Cleanup(func() { slog.SetDefault(orig) })
	return h
}

func findRecord(records []capturedRecord, msg string) (capturedRecord, bool) {
	for _, r := range records {
		if r.Msg == msg {
			return r, true
		}
	}
	return capturedRecord{}, false
}

func TestSourceNormalizationUnmapsIPv4InIPv6(t *testing.T) {
	got := SourceFromString("[::ffff:192.0.2.15]:54321")
	want := netip.MustParseAddrPort("192.0.2.15:54321")
	if got != want {
		t.Fatalf("SourceFromString = %v, want %v", got, want)
	}
	if ap := SourceFromAddr(&net.TCPAddr{IP: net.ParseIP("::ffff:198.51.100.7"), Port: 8080}); ap != netip.MustParseAddrPort("198.51.100.7:8080") {
		t.Fatalf("SourceFromAddr = %v, want 198.51.100.7:8080", ap)
	}
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	if ap := SourceFromAddr(c1.RemoteAddr()); ap.IsValid() {
		t.Fatalf("expected invalid AddrPort for net.Pipe, got %v", ap)
	}
}

func TestAccessLogsDetourFailoverAndDebugCloseStats(t *testing.T) {
	logs := installCaptureLogger(t, slog.LevelDebug)

	clientPeer, upstream := tcpLoopbackPair(t)
	defer clientPeer.Close()
	defer upstream.Close()

	node := outbound.Node{
		Config: subscription.Node{Name: "Exit-US"},
		Detour: &outbound.Detour{
			Key: "relay",
			Paths: func(context.Context, outbound.Node, outbound.Networks, bool) iter.Seq[outbound.Path] {
				return slices.Values([]outbound.Path{
					{
						Dialer: failingDialer{err: errors.New("relay timeout")},
						Nodes:  []string{"Relay-A", "Exit-US"},
					},
					{
						Dialer: successTCPDialer{conn: upstream},
						Nodes:  []string{"Relay-B", "Exit-US"},
					},
				})
			},
		},
	}

	router := Router{
		Input: &InputMeta{Type: "mixed", Group: 1},
		SelectWithMeta: func(routing.Request) (strategy.Selection, RouteMeta, error) {
			return strategy.Selection{
					Candidates: []strategy.Candidate{{Node: node}},
				}, RouteMeta{
					RuleIndex:  2,
					RuleType:   "geoip",
					OutputKey:  "exit",
					OutputType: "vmess",
					ResolvedIP: netip.MustParseAddr("93.184.216.34"),
				}, nil
		},
	}

	ctx := WithRequestMeta(t.Context(), RequestMeta{
		Source:        netip.MustParseAddrPort("192.0.2.50:44444"),
		InputProtocol: "http",
		HTTPMethod:    "CONNECT",
		Username:      "alice",
	})
	conn, err := router.DialTCP(ctx, M.ParseSocksaddrHostPort("Example.COM.", 443))
	if err != nil {
		t.Fatalf("DialTCP error = %v", err)
	}

	// Verify trackedConn preserves half-close capability via Upstream()/NetConn().
	if _, ok := common.Cast[N.WriteCloser](conn); !ok {
		t.Fatal("trackedConn lost N.WriteCloser capability")
	}

	// Exchange payload to verify upload_bytes and download_bytes accounting.
	if _, err := conn.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 5)
	if _, err := clientPeer.Read(buf); err != nil {
		t.Fatal(err)
	}
	if _, err := clientPeer.Write([]byte("world!!!")); err != nil {
		t.Fatal(err)
	}
	reply := make([]byte, 8)
	if _, err := conn.Read(reply); err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()

	records := logs.snapshot()

	attemptRec, ok := findRecord(records, "upstream dial attempt failed")
	if !ok {
		t.Fatalf("missing upstream dial attempt failed log: %#v", records)
	}
	if attemptRec.Level != slog.LevelDebug || attemptRec.Attrs["detour_chain"] != "Relay-A -> Exit-US" || attemptRec.Attrs["attempt"] != int64(1) {
		t.Fatalf("unexpected attempt failure record: %#v", attemptRec)
	}

	connRec, ok := findRecord(records, "request connected")
	if !ok {
		t.Fatalf("missing request connected log: %#v", records)
	}
	if connRec.Level != slog.LevelInfo {
		t.Fatalf("connected level = %v, want INFO", connRec.Level)
	}
	for k, want := range map[string]any{
		"input":          "mixed",
		"input_protocol": "http",
		"http_method":    "CONNECT",
		"input_group":    int64(1),
		"protocol":       "tcp",
		"source_ip":      "192.0.2.50",
		"source_port":    uint64(44444),
		"username":       "alice",
		"domain":         "example.com",
		"destination":    "Example.COM.:443",
		"resolved_ip":    "93.184.216.34",
		"rule":           "routers[2]:geoip",
		"output_key":     "exit",
		"node":           "Exit-US",
		"detour_chain":   "Relay-B -> Exit-US",
		"attempts":       int64(2),
	} {
		if got := connRec.Attrs[k]; got != want {
			t.Errorf("connected attr %q = %#v (%T), want %#v (%T)", k, got, got, want, want)
		}
	}

	closeRec, ok := findRecord(records, "connection closed")
	if !ok {
		t.Fatalf("missing connection closed log: %#v", records)
	}
	if closeRec.Level != slog.LevelDebug || closeRec.Attrs["upload_bytes"] != int64(5) || closeRec.Attrs["download_bytes"] != int64(8) {
		t.Fatalf("unexpected close record: %#v", closeRec)
	}
}

func TestAccessLogsBlackholeFailureCanceledAndUDPClose(t *testing.T) {
	logs := installCaptureLogger(t, slog.LevelDebug)

	// Blackhole logs INFO "request blocked".
	blackholeRouter := Router{
		Input: &InputMeta{Type: "socks5", Group: 0},
		SelectWithMeta: func(routing.Request) (strategy.Selection, RouteMeta, error) {
			return strategy.Selection{}, RouteMeta{RuleIndex: 0, RuleType: "geosite", OutputKey: "drop", OutputType: "blackhole"}, ErrBlackhole
		},
	}
	ctx := WithRequestMeta(t.Context(), RequestMeta{Source: netip.MustParseAddrPort("192.0.2.10:12345"), InputProtocol: "socks5"})
	if _, err := blackholeRouter.DialTCP(ctx, M.ParseSocksaddrHostPort("ads.example.com", 443)); !errors.Is(err, ErrBlackhole) {
		t.Fatalf("blackhole error = %v, want ErrBlackhole", err)
	}

	// Dial failure logs WARN "request failed" and returns IsLogged(err) == true.
	failRouter := Router{
		Input: &InputMeta{Type: "tproxy", Group: 0},
		SelectWithMeta: func(routing.Request) (strategy.Selection, RouteMeta, error) {
			return strategy.Selection{
				Candidates: []strategy.Candidate{{Node: outbound.Node{Config: subscription.Node{Name: "HK-1"}, Dialer: failingDialer{err: errors.New("refused")}}}},
			}, RouteMeta{RuleIndex: 1, RuleType: "all", OutputKey: "main"}, nil
		},
	}
	_, err := failRouter.DialTCP(WithRequestMeta(t.Context(), RequestMeta{
		Source:        netip.MustParseAddrPort("192.0.2.20:33333"),
		InputProtocol: "tproxy",
	}), M.ParseSocksaddr("1.1.1.1:443"))
	if err == nil || !IsLogged(err) {
		t.Fatalf("expected marked logged error, got %v (IsLogged=%v)", err, IsLogged(err))
	}

	// UDP close tracks initial payload + subsequent WriteTo + ReadFrom bytes.
	udpConn := &countingPacketConn{readPayload: []byte("pong-reply")}
	udpRouter := Router{
		Input: &InputMeta{Type: "socks5", Group: 0},
		SelectWithMeta: func(routing.Request) (strategy.Selection, RouteMeta, error) {
			return strategy.Selection{
				Candidates: []strategy.Candidate{{Node: outbound.Node{Config: subscription.Node{Name: "UDP-1"}, Dialer: testUDPDialer{packets: udpConn}}}},
			}, RouteMeta{RuleIndex: 0, RuleType: "protocol", OutputKey: "udp_out"}, nil
		},
	}
	pc, err := udpRouter.OpenUDP(ctx, M.ParseSocksaddr("8.8.8.8:53"), []byte("pkt1"))
	if err != nil {
		t.Fatalf("OpenUDP error = %v", err)
	}
	if _, err := pc.WriteTo([]byte("pkt22"), M.ParseSocksaddr("8.8.8.8:53")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 32)
	if _, _, err := pc.ReadFrom(buf); err != nil {
		t.Fatal(err)
	}
	_ = pc.Close()

	records := logs.snapshot()

	blocked, ok := findRecord(records, "request blocked")
	if !ok || blocked.Level != slog.LevelInfo || blocked.Attrs["domain"] != "ads.example.com" || blocked.Attrs["rule"] != "routers[0]:geosite" {
		t.Fatalf("unexpected blocked record: %#v (ok=%v)", blocked, ok)
	}

	failed, ok := findRecord(records, "request failed")
	if !ok || failed.Level != slog.LevelWarn || failed.Attrs["destination_ip"] != "1.1.1.1" || failed.Attrs["attempts"] != int64(1) {
		t.Fatalf("unexpected failed record: %#v (ok=%v)", failed, ok)
	}
	if _, hasDomain := failed.Attrs["domain"]; hasDomain {
		t.Fatalf("pure IP request should not emit domain attr: %#v", failed.Attrs)
	}

	udpClosed, ok := findRecord(records, "connection closed")
	if !ok || udpClosed.Attrs["protocol"] != "udp" || udpClosed.Attrs["upload_bytes"] != int64(9) || udpClosed.Attrs["download_bytes"] != int64(10) {
		t.Fatalf("unexpected UDP close record: %#v (ok=%v)", udpClosed, ok)
	}
}

type successTCPDialer struct {
	outbound.Dialer
	conn net.Conn
}

func (d successTCPDialer) DialTCP(context.Context, M.Socksaddr) (net.Conn, error) {
	return d.conn, nil
}

type countingPacketConn struct {
	net.PacketConn
	readPayload []byte
}

func (c *countingPacketConn) WriteTo(p []byte, _ net.Addr) (int, error) { return len(p), nil }
func (c *countingPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	n := copy(p, c.readPayload)
	return n, &net.UDPAddr{IP: net.IPv4(8, 8, 8, 8), Port: 53}, nil
}
func (c *countingPacketConn) Close() error                     { return nil }
func (c *countingPacketConn) SetWriteDeadline(time.Time) error { return nil }

func TestConnTrackerTracksFiltersAndForceClosesRelay(t *testing.T) {
	tracker := NewConnTracker()

	clientSide, serverClient := tcpLoopbackPair(t)
	defer clientSide.Close()
	defer serverClient.Close()
	upstreamSide, originSide := tcpLoopbackPair(t)
	defer upstreamSide.Close()
	defer originSide.Close()

	router := Router{
		Input:   &InputMeta{Type: "socks5", Group: 0},
		Tracker: tracker,
		SelectWithMeta: func(routing.Request) (strategy.Selection, RouteMeta, error) {
			return strategy.Selection{
					Candidates: []strategy.Candidate{{
						Node: outbound.Node{
							Config: subscription.Node{Name: "HK-01"},
							Dialer: successTCPDialer{conn: upstreamSide},
						},
					}},
				}, RouteMeta{
					RuleIndex: 0,
					RuleType:  "domain_suffix",
					OutputKey: "main",
				}, nil
		},
	}

	ctx := WithRequestMeta(t.Context(), RequestMeta{
		Source:        netip.MustParseAddrPort("192.0.2.88:55555"),
		InputProtocol: "socks5",
	})
	conn, err := router.DialTCP(ctx, M.ParseSocksaddrHostPort("stream.example.com", 443))
	if err != nil {
		t.Fatalf("DialTCP error = %v", err)
	}

	relayDone := make(chan struct{})
	go func() {
		defer close(relayDone)
		RelayTCP(t.Context(), serverClient, conn, serverClient)
	}()

	// Push bytes through relay so upload/download counters are non-zero.
	if _, err := clientSide.Write([]byte("ping-123")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 8)
	if _, err := originSide.Read(buf); err != nil {
		t.Fatal(err)
	}
	if _, err := originSide.Write([]byte("pong-4567")); err != nil {
		t.Fatal(err)
	}
	reply := make([]byte, 9)
	if _, err := clientSide.Read(reply); err != nil {
		t.Fatal(err)
	}

	if tracker.Count() != 1 {
		t.Fatalf("Count = %d, want 1", tracker.Count())
	}
	listed := tracker.List(ConnectionFilter{Protocol: "tcp", OutputKey: "main", Domain: "STREAM.example.com"})
	if len(listed) != 1 {
		t.Fatalf("List filtered = %d, want 1", len(listed))
	}
	info := listed[0]
	if info.SourceIP != "192.0.2.88" || info.Node != "HK-01" || info.UploadBytes != 8 || info.DownloadBytes != 9 {
		t.Fatalf("unexpected ConnectionInfo: %+v", info)
	}
	if empty := tracker.List(ConnectionFilter{OutputKey: "other"}); len(empty) != 0 {
		t.Fatalf("expected 0 connections for non-matching filter, got %d", len(empty))
	}

	// Force-close by ID should terminate RelayTCP promptly without deadlock.
	if !tracker.Close(info.ID) {
		t.Fatalf("Close(%d) returned false", info.ID)
	}
	if tracker.Close(info.ID) {
		t.Fatalf("second Close(%d) returned true", info.ID)
	}
	select {
	case <-relayDone:
	case <-time.After(2 * time.Second):
		t.Fatal("RelayTCP did not exit after ConnTracker.Close")
	}
	if tracker.Count() != 0 {
		t.Fatalf("Count after close = %d, want 0", tracker.Count())
	}
}
