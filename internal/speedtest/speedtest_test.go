package speedtest

import (
	"context"
	"errors"
	"math"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

func TestByteSizeParsingAndYAML(t *testing.T) {
	valid := []struct {
		yamlText string
		want     ByteSize
	}{
		{`0`, 0},
		{`4096`, 4096},
		{`"0"`, 0},
		{`"512B"`, 512},
		{`"10KB"`, 10_000},
		{`"10KiB"`, 10 * 1024},
		{`"8MiB"`, 8 << 20},
		{`"10MB"`, 10_000_000},
		{`"1.5MiB"`, (1 << 20) + (512 << 10)},
		{`"2GB"`, 2_000_000_000},
		{`"1GiB"`, 1 << 30},
	}
	for _, tc := range valid {
		t.Run(tc.yamlText, func(t *testing.T) {
			var got ByteSize
			if err := yaml.Unmarshal([]byte(tc.yamlText), &got); err != nil {
				t.Fatalf("yaml.Unmarshal(%s) error = %v", tc.yamlText, err)
			}
			if got != tc.want {
				t.Fatalf("got %d, want %d", got, tc.want)
			}
		})
	}

	invalid := []string{`-1`, `"-5MB"`, `""`, `"abc"`, `"10TB"`, `1.5`, `true`, `[1]`}
	for _, raw := range invalid {
		t.Run("invalid_"+raw, func(t *testing.T) {
			var got ByteSize
			if err := yaml.Unmarshal([]byte(raw), &got); err == nil {
				t.Fatalf("yaml.Unmarshal(%s) succeeded (%v), want error", raw, got)
			}
		})
	}
}

func TestBandwidthParsingAndFormatting(t *testing.T) {
	valid := []struct {
		yamlText string
		want     Bandwidth
	}{
		{`0`, 0},
		{`1250000`, 1_250_000},
		{`"0"`, 0},
		{`"8bps"`, 1},
		{`"800Kbps"`, 100_000},
		{`"20Mbps"`, 2_500_000},
		{`"1Gbps"`, 125_000_000},
		{`"2MB/s"`, 2_000_000},
		{`"1MiB/s"`, 1 << 20},
		{`"512KiB/s"`, 512 << 10},
		{`"1.5Mbps"`, 187_500},
	}
	for _, tc := range valid {
		t.Run(tc.yamlText, func(t *testing.T) {
			var got Bandwidth
			if err := yaml.Unmarshal([]byte(tc.yamlText), &got); err != nil {
				t.Fatalf("yaml.Unmarshal(%s) error = %v", tc.yamlText, err)
			}
			if got != tc.want {
				t.Fatalf("got %d B/s, want %d B/s", got, tc.want)
			}
		})
	}

	invalid := []string{`-1`, `"-10Mbps"`, `""`, `"abc"`, `"10MB"`, `1.5`, `true`, `{}`}
	for _, raw := range invalid {
		t.Run("invalid_"+raw, func(t *testing.T) {
			var got Bandwidth
			if err := yaml.Unmarshal([]byte(raw), &got); err == nil {
				t.Fatalf("yaml.Unmarshal(%s) succeeded (%v), want error", raw, got)
			}
		})
	}

	if got := FormatBandwidth(0); got != "0bps" {
		t.Fatalf("FormatBandwidth(0) = %q, want 0bps", got)
	}
	if got := FormatBandwidth(12_500_000); got != "100.00Mbps" {
		t.Fatalf("FormatBandwidth(12.5MB/s) = %q, want 100.00Mbps", got)
	}
	if got := FormatBandwidth(250_000_000); got != "2.00Gbps" {
		t.Fatalf("FormatBandwidth(250MB/s) = %q, want 2.00Gbps", got)
	}
}

func TestComputeRTTStats(t *testing.T) {
	samples := []time.Duration{
		10 * time.Millisecond,
		20 * time.Millisecond,
		14 * time.Millisecond,
		30 * time.Millisecond,
		16 * time.Millisecond,
	}
	stats := ComputeRTTStats(samples)
	if stats.Samples != 5 {
		t.Fatalf("Samples = %d, want 5", stats.Samples)
	}
	if stats.Min != 10*time.Millisecond || stats.Max != 30*time.Millisecond {
		t.Fatalf("Min/Max = %v/%v, want 10ms/30ms", stats.Min, stats.Max)
	}
	if stats.Avg != 18*time.Millisecond {
		t.Fatalf("Avg = %v, want 18ms", stats.Avg)
	}
	if stats.Median != 16*time.Millisecond {
		t.Fatalf("Median = %v, want 16ms", stats.Median)
	}
	if stats.P95 != 30*time.Millisecond {
		t.Fatalf("P95 = %v, want 30ms", stats.P95)
	}
	// Successive diffs: |20-10|=10, |14-20|=6, |30-14|=16, |16-30|=14 -> sum=46 / 4 = 11.5ms
	if stats.Jitter != 11500*time.Microsecond {
		t.Fatalf("Jitter = %v, want 11.5ms", stats.Jitter)
	}
}

func startTestServer(t *testing.T, modify func(*ServerConfig)) *Server {
	t.Helper()
	cfg := DefaultServerConfig()
	cfg.Listen = "127.0.0.1:0"
	cfg.Token = "test-secret-token"
	if modify != nil {
		modify(&cfg)
	}
	srv, err := Listen(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("server exited with error: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Error("server did not shut down cleanly")
		}
	})
	return srv
}

func TestServerRequiresTokenAndRejectsInvalidAuth(t *testing.T) {
	cfg := DefaultServerConfig()
	cfg.Listen = "127.0.0.1:0"
	cfg.Token = ""
	if _, err := Listen(t.Context(), cfg); err == nil {
		t.Fatal("Listen succeeded with empty token, want error")
	}

	srv := startTestServer(t, nil)

	// Empty client token rejected locally.
	_, err := Probe(t.Context(), nil, ClientConfig{
		Server: srv.Addr().String(),
		Token:  "",
	})
	if err == nil || !strings.Contains(err.Error(), "token") {
		t.Fatalf("empty client token error = %v, want token validation error", err)
	}

	// Wrong token rejected by server with ErrCodeUnauthorized.
	_, err = Probe(t.Context(), nil, ClientConfig{
		Server:    srv.Addr().String(),
		Token:     "wrong-token",
		PingCount: 2,
	})
	var protoErr *ProtocolError
	if !errors.As(err, &protoErr) || protoErr.Code != ErrCodeUnauthorized {
		t.Fatalf("wrong token error = %v, want ProtocolError(ErrCodeUnauthorized)", err)
	}
}

func TestProbeFullRTTDownloadUploadAndCaps(t *testing.T) {
	srv := startTestServer(t, func(cfg *ServerConfig) {
		cfg.MaxDownloadBytes = ByteSize(512 << 10)
		cfg.MaxDownloadDuration = 2 * time.Second
		cfg.MaxUploadBytes = ByteSize(256 << 10)
		cfg.MaxUploadDuration = 2 * time.Second
		cfg.MaxPingCount = 4
	})

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// Request larger caps than server allows; server clamps cleanly without error.
	res, err := Probe(ctx, nil, ClientConfig{
		Server:           srv.Addr().String(),
		Token:            "test-secret-token",
		PingCount:        10, // clamped to server MaxPingCount=4
		DownloadBytes:    ByteSize(4 << 20),
		DownloadDuration: 5 * time.Second,
		UploadBytes:      ByteSize(4 << 20),
		UploadDuration:   5 * time.Second,
		WarmupDuration:   50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Probe failed: %v", err)
	}
	if res.RTT.Samples != 4 {
		t.Fatalf("RTT.Samples = %d, want 4 (server cap)", res.RTT.Samples)
	}
	if res.DownloadBytesPerSec == 0 || res.DownloadBytes == 0 {
		t.Fatalf("unexpected zero download metrics: %+v", res)
	}
	if res.UploadBytesPerSec == 0 || res.UploadBytes == 0 {
		t.Fatalf("unexpected zero upload metrics: %+v", res)
	}

	// Split ProbeRTT and ProbeBandwidth also succeed cleanly.
	rttRes, err := ProbeRTT(ctx, nil, ClientConfig{
		Server:    srv.Addr().String(),
		Token:     "test-secret-token",
		PingCount: 3,
	})
	if err != nil {
		t.Fatalf("ProbeRTT failed: %v", err)
	}
	if rttRes.RTT.Samples != 3 || rttRes.DownloadBytesPerSec != 0 || rttRes.UploadBytesPerSec != 0 {
		t.Fatalf("unexpected ProbeRTT result: %+v", rttRes)
	}

	bwRes, err := ProbeBandwidth(ctx, nil, ClientConfig{
		Server:           srv.Addr().String(),
		Token:            "test-secret-token",
		DownloadBytes:    ByteSize(256 << 10),
		DownloadDuration: time.Second,
	})
	if err != nil {
		t.Fatalf("ProbeBandwidth failed: %v", err)
	}
	if bwRes.RTT.Samples != 0 || bwRes.DownloadBytesPerSec == 0 || bwRes.UploadBytesPerSec != 0 {
		t.Fatalf("unexpected ProbeBandwidth result: %+v", bwRes)
	}
}

type throttledConn struct {
	net.Conn
	readBPS  float64
	writeBPS float64
	readMu   sync.Mutex
	writeMu  sync.Mutex
	nextRead time.Time
	nextWr   time.Time
}

func (c *throttledConn) pace(mu *sync.Mutex, next *time.Time, bps float64, n int) {
	if bps <= 0 || n <= 0 {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	now := time.Now()
	if next.IsZero() || next.Before(now) {
		*next = now
	}
	dur := time.Duration(float64(n) / bps * float64(time.Second))
	*next = next.Add(dur)
	if wait := time.Until(*next); wait > 0 {
		time.Sleep(wait)
	}
}

func (c *throttledConn) Read(p []byte) (int, error) {
	if c.readBPS > 0 && len(p) > 8192 {
		p = p[:8192]
	}
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.pace(&c.readMu, &c.nextRead, c.readBPS, n)
	}
	return n, err
}

func (c *throttledConn) Write(p []byte) (int, error) {
	if c.writeBPS <= 0 {
		return c.Conn.Write(p)
	}
	total := 0
	for len(p) > 0 {
		chunk := p
		if len(chunk) > 8192 {
			chunk = chunk[:8192]
		}
		c.pace(&c.writeMu, &c.nextWr, c.writeBPS, len(chunk))
		n, err := c.Conn.Write(chunk)
		total += n
		if err != nil {
			return total, err
		}
		p = p[n:]
	}
	return total, nil
}

func TestThrottledDownloadAndUploadAccuracy(t *testing.T) {
	srv := startTestServer(t, nil)

	const targetDownBPS = 400_000.0 // 400 KB/s (3.2 Mbps)
	const targetUpBPS = 300_000.0   // 300 KB/s (2.4 Mbps)

	dial := func(ctx context.Context, addr string) (net.Conn, error) {
		raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}
		return &throttledConn{Conn: raw, readBPS: targetDownBPS, writeBPS: targetUpBPS}, nil
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	res, err := Probe(ctx, dial, ClientConfig{
		Server:           srv.Addr().String(),
		Token:            "test-secret-token",
		PingCount:        3,
		DownloadBytes:    ByteSize(512 << 10),
		DownloadDuration: 2 * time.Second,
		UploadBytes:      ByteSize(384 << 10),
		UploadDuration:   2 * time.Second,
		WarmupDuration:   150 * time.Millisecond,
		ChunkSize:        16 * 1024,
	})
	if err != nil {
		t.Fatalf("throttled Probe failed: %v", err)
	}

	downRatio := math.Abs(float64(res.DownloadBytesPerSec)-targetDownBPS) / targetDownBPS
	if downRatio > 0.30 {
		t.Fatalf("download rate = %d B/s, want ~%.0f B/s (error %.1f%%)", res.DownloadBytesPerSec, targetDownBPS, downRatio*100)
	}
	upRatio := math.Abs(float64(res.UploadBytesPerSec)-targetUpBPS) / targetUpBPS
	if upRatio > 0.30 {
		t.Fatalf("upload rate = %d B/s, want ~%.0f B/s (error %.1f%%)", res.UploadBytesPerSec, targetUpBPS, upRatio*100)
	}
}

func TestServerMaxConnsLimit(t *testing.T) {
	srv := startTestServer(t, func(cfg *ServerConfig) {
		cfg.MaxConns = 1
		cfg.IdleTimeout = 2 * time.Second
	})

	// Hold the single slot open with a connected raw TCP client.
	holder, err := net.Dial("tcp", srv.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = holder.Close() })

	// Give server accept loop a moment to register holder in semaphore.
	deadline := time.Now().Add(time.Second)
	for {
		_, err := ProbeRTT(t.Context(), nil, ClientConfig{
			Server:    srv.Addr().String(),
			Token:     "test-secret-token",
			PingCount: 1,
		})
		var protoErr *ProtocolError
		if errors.As(err, &protoErr) && protoErr.Code == ErrCodeServerBusy {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected ErrCodeServerBusy when max_conns=1 is full, last err = %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
