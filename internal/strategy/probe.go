package strategy

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	M "github.com/sagernet/sing/common/metadata"
	"golang.org/x/net/dns/dnsmessage"
	"gopkg.in/yaml.v3"

	"proxy-selector/internal/outbound"
	"proxy-selector/internal/speedtest"
)

const (
	ProbeTypeHTTP      = "http"
	ProbeTypeSpeedtest = "speedtest"

	defaultProbeWorkers             = 8
	defaultMaxFailedTimes           = 5
	defaultMaxDelayHistory          = 10
	defaultDrainLimit               = 64 * 1024
	defaultHTTPTimeout              = 5 * time.Second
	defaultSpeedtestBaseTimeout     = 15 * time.Second
	defaultSpeedtestPingCount       = 5
	defaultSpeedtestDownloadBytes   = speedtest.ByteSize(8 << 20)
	defaultSpeedtestDownloadDur     = 3 * time.Second
	defaultSpeedtestUploadFallbackB = speedtest.ByteSize(8 << 20)
	defaultSpeedtestUploadFallbackD = 3 * time.Second
	defaultSpeedtestWarmup          = 200 * time.Millisecond
	defaultBandwidthConcurrency     = 1
)

type HTTPProbeOptions struct {
	URL            string         `yaml:"url"`
	Method         string         `yaml:"method"`
	ExpectedStatus ExpectedStatus `yaml:"expected_status"`
	UnifiedDelay   bool           `yaml:"unified_delay"`
}

func DefaultHTTPProbeOptions() HTTPProbeOptions {
	return HTTPProbeOptions{
		URL:            "https://www.gstatic.com/generate_204",
		Method:         http.MethodGet,
		ExpectedStatus: defaultExpectedStatus(),
	}
}

type SpeedtestProbeOptions struct {
	Server               string             `yaml:"server"`
	Token                string             `yaml:"token"`
	PingCount            int                `yaml:"ping_count"`
	DownloadBytes        speedtest.ByteSize `yaml:"download_bytes"`
	DownloadDuration     time.Duration      `yaml:"download_duration"`
	UploadBytes          speedtest.ByteSize `yaml:"upload_bytes"`
	UploadDuration       time.Duration      `yaml:"upload_duration"`
	WarmupDuration       time.Duration      `yaml:"warmup_duration"`
	BandwidthConcurrency int                `yaml:"bandwidth_concurrency"`
	BandwidthInterval    time.Duration      `yaml:"bandwidth_interval"`
}

func DefaultSpeedtestProbeOptions() SpeedtestProbeOptions {
	return SpeedtestProbeOptions{
		PingCount:            defaultSpeedtestPingCount,
		DownloadBytes:        defaultSpeedtestDownloadBytes,
		DownloadDuration:     defaultSpeedtestDownloadDur,
		WarmupDuration:       defaultSpeedtestWarmup,
		BandwidthConcurrency: defaultBandwidthConcurrency,
	}
}

type ProbeOptions struct {
	Type           string
	Interval       time.Duration
	Timeout        time.Duration
	UDPDNS         string
	Lazy           bool
	MaxFailedTimes int
	Concurrency    int
	HTTP           HTTPProbeOptions
	Speedtest      SpeedtestProbeOptions
}

type probeFields[Options any] struct {
	Type           string         `yaml:"type"`
	Interval       time.Duration  `yaml:"interval"`
	Timeout        *time.Duration `yaml:"timeout"`
	UDPDNS         string         `yaml:"udp_dns"`
	Lazy           bool           `yaml:"lazy"`
	MaxFailedTimes int            `yaml:"max_failed_times"`
	Concurrency    int            `yaml:"concurrency"`
	Options        Options        `yaml:"options"`
}

// UnmarshalYAML uses the enclosing strict YAML decoder (KnownFields) so unknown
// top-level probe fields and cross-type options are rejected while preserving anchors.
func (p *ProbeOptions) UnmarshalYAML(decode func(any) error) error {
	header := probeFields[yaml.Node]{Type: ProbeTypeHTTP}
	if err := decode(&header); err != nil {
		return err
	}
	defaults := DefaultProbeOptions()
	switch header.Type {
	case ProbeTypeHTTP:
		wire := probeFields[HTTPProbeOptions]{
			Type:           ProbeTypeHTTP,
			Interval:       defaults.Interval,
			UDPDNS:         defaults.UDPDNS,
			MaxFailedTimes: defaults.MaxFailedTimes,
			Concurrency:    defaults.Concurrency,
			Options:        DefaultHTTPProbeOptions(),
		}
		if err := decode(&wire); err != nil {
			return err
		}
		timeout := defaults.Timeout
		if wire.Timeout != nil {
			timeout = *wire.Timeout
		}
		*p = ProbeOptions{
			Type:           wire.Type,
			Interval:       wire.Interval,
			Timeout:        timeout,
			UDPDNS:         wire.UDPDNS,
			Lazy:           wire.Lazy,
			MaxFailedTimes: wire.MaxFailedTimes,
			Concurrency:    wire.Concurrency,
			HTTP:           wire.Options,
			Speedtest:      DefaultSpeedtestProbeOptions(),
		}
	case ProbeTypeSpeedtest:
		wire := probeFields[SpeedtestProbeOptions]{
			Type:           ProbeTypeSpeedtest,
			Interval:       defaults.Interval,
			UDPDNS:         defaults.UDPDNS,
			MaxFailedTimes: defaults.MaxFailedTimes,
			Concurrency:    defaults.Concurrency,
			Options:        DefaultSpeedtestProbeOptions(),
		}
		if err := decode(&wire); err != nil {
			return err
		}
		timeout := defaultSpeedtestTimeout(wire.Options)
		if wire.Timeout != nil {
			timeout = *wire.Timeout
		}
		*p = ProbeOptions{
			Type:           wire.Type,
			Interval:       wire.Interval,
			Timeout:        timeout,
			UDPDNS:         wire.UDPDNS,
			Lazy:           wire.Lazy,
			MaxFailedTimes: wire.MaxFailedTimes,
			Concurrency:    wire.Concurrency,
			HTTP:           DefaultHTTPProbeOptions(),
			Speedtest:      wire.Options,
		}
	default:
		return fmt.Errorf("unknown selection.options.probe.type %q", header.Type)
	}
	return nil
}

func defaultSpeedtestTimeout(opts SpeedtestProbeOptions) time.Duration {
	var dlDur time.Duration
	if opts.DownloadBytes > 0 && opts.DownloadDuration > 0 {
		dlDur = opts.DownloadDuration
	}
	var ulDur time.Duration
	if opts.UploadBytes > 0 || opts.UploadDuration > 0 {
		ulDur = opts.UploadDuration
		if ulDur == 0 {
			ulDur = defaultSpeedtestUploadFallbackD
		}
	}
	budget := dlDur + ulDur + 5*time.Second
	if budget < defaultSpeedtestBaseTimeout {
		return defaultSpeedtestBaseTimeout
	}
	return budget
}

type compiledProbe struct {
	probeType            string
	httpURL              string
	method               string
	expectedStatus       ExpectedStatus
	unifiedDelay         bool
	speedtest            speedtest.ClientConfig
	downloadEnabled      bool
	uploadEnabled        bool
	bandwidthConcurrency int
	bandwidthInterval    time.Duration
	udpEnabled           bool
	dns                  netip.AddrPort
	concurrency          int
}

func DefaultProbeOptions() ProbeOptions {
	return ProbeOptions{
		Type:           ProbeTypeHTTP,
		Interval:       time.Minute,
		Timeout:        defaultHTTPTimeout,
		UDPDNS:         "1.1.1.1:53",
		MaxFailedTimes: defaultMaxFailedTimes,
		Concurrency:    defaultProbeWorkers,
		HTTP:           DefaultHTTPProbeOptions(),
		Speedtest:      DefaultSpeedtestProbeOptions(),
	}
}

func (p ProbeOptions) validate() (compiledProbe, error) {
	if p.Interval < 0 {
		return compiledProbe{}, errors.New("selection.options.probe.interval must be nonnegative")
	}
	if p.Timeout <= 0 {
		return compiledProbe{}, errors.New("selection.options.probe.timeout must be positive")
	}
	if p.MaxFailedTimes < 0 {
		return compiledProbe{}, errors.New("selection.options.probe.max_failed_times must be nonnegative")
	}
	if p.Concurrency <= 0 {
		return compiledProbe{}, errors.New("selection.options.probe.concurrency must be positive")
	}

	probeType := p.Type
	if probeType == "" {
		probeType = ProbeTypeHTTP
	}

	compiled := compiledProbe{
		probeType:   probeType,
		concurrency: p.Concurrency,
	}

	switch probeType {
	case ProbeTypeHTTP:
		u, err := url.Parse(p.HTTP.URL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
			return compiledProbe{}, errors.New("selection.options.probe.options.url must be an HTTP(S) URL")
		}
		method := http.MethodGet
		if trimmed := strings.TrimSpace(p.HTTP.Method); trimmed != "" {
			switch strings.ToUpper(trimmed) {
			case http.MethodGet:
				method = http.MethodGet
			case http.MethodHead:
				method = http.MethodHead
			default:
				return compiledProbe{}, errors.New("selection.options.probe.options.method must be get or head")
			}
		}
		expected := p.HTTP.ExpectedStatus
		if expected.isZero() {
			expected = defaultExpectedStatus()
		}
		compiled.httpURL = p.HTTP.URL
		compiled.method = method
		compiled.expectedStatus = expected
		compiled.unifiedDelay = p.HTTP.UnifiedDelay

	case ProbeTypeSpeedtest:
		st := p.Speedtest
		host, portStr, err := net.SplitHostPort(strings.TrimSpace(st.Server))
		if err != nil || strings.TrimSpace(host) == "" {
			return compiledProbe{}, errors.New("selection.options.probe.options.server must be host:port")
		}
		port, err := strconv.Atoi(portStr)
		if err != nil || port <= 0 || port > 65535 {
			return compiledProbe{}, errors.New("selection.options.probe.options.server has invalid port")
		}
		if strings.TrimSpace(st.Token) == "" {
			return compiledProbe{}, errors.New("selection.options.probe.options.token must be non-empty")
		}
		if st.PingCount <= 0 {
			return compiledProbe{}, errors.New("selection.options.probe.options.ping_count must be positive")
		}
		if st.DownloadDuration < 0 {
			return compiledProbe{}, errors.New("selection.options.probe.options.download_duration must be nonnegative")
		}
		if st.UploadDuration < 0 {
			return compiledProbe{}, errors.New("selection.options.probe.options.upload_duration must be nonnegative")
		}
		if st.WarmupDuration < 0 {
			return compiledProbe{}, errors.New("selection.options.probe.options.warmup_duration must be nonnegative")
		}
		if st.BandwidthConcurrency <= 0 {
			return compiledProbe{}, errors.New("selection.options.probe.options.bandwidth_concurrency must be positive")
		}
		if st.BandwidthInterval < 0 {
			return compiledProbe{}, errors.New("selection.options.probe.options.bandwidth_interval must be nonnegative")
		}

		dlBytes := st.DownloadBytes
		dlDur := st.DownloadDuration
		downloadEnabled := dlBytes > 0 && dlDur > 0
		if !downloadEnabled {
			dlBytes = 0
			dlDur = 0
		}

		ulBytes := st.UploadBytes
		ulDur := st.UploadDuration
		uploadEnabled := ulBytes > 0 || ulDur > 0
		if uploadEnabled {
			if ulBytes == 0 {
				ulBytes = defaultSpeedtestUploadFallbackB
			}
			if ulDur == 0 {
				ulDur = defaultSpeedtestUploadFallbackD
			}
		}

		var bwBudget time.Duration
		if downloadEnabled {
			bwBudget += dlDur
		}
		if uploadEnabled {
			bwBudget += ulDur
		}
		if bwBudget > 0 && p.Timeout <= bwBudget {
			return compiledProbe{}, errors.New("selection.options.probe.timeout must exceed speedtest download_duration + upload_duration")
		}

		clientCfg := speedtest.ClientConfig{
			Server:           strings.TrimSpace(st.Server),
			Token:            st.Token,
			PingCount:        st.PingCount,
			DownloadBytes:    dlBytes,
			DownloadDuration: dlDur,
			UploadBytes:      ulBytes,
			UploadDuration:   ulDur,
			WarmupDuration:   st.WarmupDuration,
		}
		if err := clientCfg.Validate(); err != nil {
			return compiledProbe{}, fmt.Errorf("selection.options.probe.options: %w", err)
		}
		compiled.speedtest = clientCfg
		compiled.downloadEnabled = downloadEnabled
		compiled.uploadEnabled = uploadEnabled
		compiled.bandwidthConcurrency = st.BandwidthConcurrency
		compiled.bandwidthInterval = st.BandwidthInterval

	default:
		return compiledProbe{}, fmt.Errorf("unknown selection.options.probe.type %q", probeType)
	}

	if p.UDPDNS != "" {
		dns, err := netip.ParseAddrPort(p.UDPDNS)
		if err != nil || dns.Port() == 0 || dns.Addr().Zone() != "" {
			return compiledProbe{}, errors.New("selection.options.probe.udp_dns must be empty or an IP address and port")
		}
		compiled.udpEnabled = true
		compiled.dns = netip.AddrPortFrom(dns.Addr().Unmap(), dns.Port())
	}
	return compiled, nil
}

func (p *probePool) measureHTTP(ctx context.Context, node outbound.Node) (time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, p.options.Timeout)
	defer cancel()
	return outbound.TryPaths(ctx, node, outbound.NetworkTCP, true, func(ctx context.Context, dialer outbound.Dialer) (time.Duration, error) {
		return probeHTTP(ctx, dialer, p.compiled)
	})
}

func (p *probePool) measureUDP(ctx context.Context, node outbound.Node) (time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, p.options.Timeout)
	defer cancel()
	return outbound.TryPaths(ctx, node, outbound.NetworkUDP, true, func(ctx context.Context, dialer outbound.Dialer) (time.Duration, error) {
		start := time.Now()
		err := probeDNS(ctx, dialer, p.compiled.dns)
		return time.Since(start), err
	})
}

func (p *probePool) measureSpeedtestAll(ctx context.Context, node outbound.Node) (ProbeMetrics, error) {
	ctx, cancel := context.WithTimeout(ctx, p.options.Timeout)
	defer cancel()
	res, err := outbound.TryPaths(ctx, node, outbound.NetworkTCP, true, func(ctx context.Context, dialer outbound.Dialer) (speedtest.Result, error) {
		return speedtest.Probe(ctx, dialTCPFunc(dialer), p.compiled.speedtest)
	})
	if err != nil {
		return ProbeMetrics{}, err
	}
	return metricsFromSpeedtest(res, time.Now()), nil
}

func (p *probePool) measureSpeedtestRTT(ctx context.Context, node outbound.Node) (ProbeMetrics, error) {
	ctx, cancel := context.WithTimeout(ctx, p.options.Timeout)
	defer cancel()
	res, err := outbound.TryPaths(ctx, node, outbound.NetworkTCP, true, func(ctx context.Context, dialer outbound.Dialer) (speedtest.Result, error) {
		return speedtest.ProbeRTT(ctx, dialTCPFunc(dialer), p.compiled.speedtest)
	})
	if err != nil {
		return ProbeMetrics{}, err
	}
	return metricsFromSpeedtest(res, time.Time{}), nil
}

func (p *probePool) measureSpeedtestBandwidth(ctx context.Context, node outbound.Node) (ProbeMetrics, error) {
	ctx, cancel := context.WithTimeout(ctx, p.options.Timeout)
	defer cancel()
	res, err := outbound.TryPaths(ctx, node, outbound.NetworkTCP, true, func(ctx context.Context, dialer outbound.Dialer) (speedtest.Result, error) {
		return speedtest.ProbeBandwidth(ctx, dialTCPFunc(dialer), p.compiled.speedtest)
	})
	if err != nil {
		return ProbeMetrics{}, err
	}
	return metricsFromSpeedtest(res, time.Now()), nil
}

func dialTCPFunc(dialer outbound.Dialer) speedtest.DialFunc {
	return func(ctx context.Context, addr string) (net.Conn, error) {
		return dialer.DialTCP(ctx, M.ParseSocksaddr(addr))
	}
}

func metricsFromSpeedtest(res speedtest.Result, bwTime time.Time) ProbeMetrics {
	m := ProbeMetrics{
		Latency:             res.RTT.Median,
		ConnectLatency:      res.ConnectLatency,
		HandshakeLatency:    res.HandshakeLatency,
		RTTMin:              res.RTT.Min,
		RTTAvg:              res.RTT.Avg,
		RTTMedian:           res.RTT.Median,
		RTTP95:              res.RTT.P95,
		RTTMax:              res.RTT.Max,
		Jitter:              res.RTT.Jitter,
		DownloadBytesPerSec: res.DownloadBytesPerSec,
		UploadBytesPerSec:   res.UploadBytesPerSec,
	}
	if (res.DownloadBytesPerSec > 0 || res.UploadBytesPerSec > 0) && !bwTime.IsZero() {
		m.BandwidthMeasuredAt = bwTime
	}
	return m
}

type unexpectedStatusError struct {
	got      int
	expected string
}

func (e unexpectedStatusError) Error() string {
	return fmt.Errorf("HTTP probe received status %d (expected %s)", e.got, e.expected).Error()
}

func probeHTTP(ctx context.Context, dialer outbound.Dialer, opts compiledProbe) (time.Duration, error) {
	transport := &http.Transport{
		DisableKeepAlives: !opts.unifiedDelay,
		DialContext: func(dialCtx context.Context, _ string, addr string) (net.Conn, error) {
			return dialer.DialTCP(dialCtx, M.ParseSocksaddr(addr))
		},
	}
	if opts.unifiedDelay {
		transport.MaxIdleConns = 1
		transport.MaxIdleConnsPerHost = 1
	}
	defer transport.CloseIdleConnections()
	client := http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	doRequest := func(reqCtx context.Context) (latency time.Duration, reused bool, canReuse bool, err error) {
		traceCtx := httptrace.WithClientTrace(reqCtx, &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) {
				reused = info.Reused
			},
		})
		req, err := http.NewRequestWithContext(traceCtx, opts.method, opts.httpURL, nil)
		if err != nil {
			return 0, false, false, errors.New("invalid HTTP probe request")
		}
		start := time.Now()
		resp, err := client.Do(req)
		latency = time.Since(start)
		if err != nil {
			var requestErr *url.Error
			if errors.As(err, &requestErr) {
				return latency, reused, false, requestErr.Err
			}
			return latency, reused, false, err
		}
		if opts.unifiedDelay && !resp.Close {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, defaultDrainLimit))
		}
		_ = resp.Body.Close()
		if !opts.expectedStatus.Match(resp.StatusCode) {
			return latency, reused, false, unexpectedStatusError{got: resp.StatusCode, expected: opts.expectedStatus.String()}
		}
		return latency, reused, !resp.Close, nil
	}

	firstLatency, _, canReuse, err := doRequest(ctx)
	if err != nil {
		return firstLatency, err
	}
	if !opts.unifiedDelay || !canReuse || ctx.Err() != nil {
		return firstLatency, nil
	}
	secondLatency, reused, _, err := doRequest(ctx)
	if err != nil {
		var statusErr unexpectedStatusError
		if errors.As(err, &statusErr) {
			return secondLatency, err
		}
		return firstLatency, nil
	}
	if !reused {
		return firstLatency, nil
	}
	return secondLatency, nil
}

func probeDNS(ctx context.Context, dialer outbound.Dialer, dns netip.AddrPort) error {
	var transaction [2]byte
	rand.Read(transaction[:])
	question := dnsmessage.Question{
		Name:  dnsmessage.MustNewName("example.com."),
		Type:  dnsmessage.TypeA,
		Class: dnsmessage.ClassINET,
	}
	query := dnsmessage.Message{
		Header: dnsmessage.Header{
			ID:               binary.BigEndian.Uint16(transaction[:]),
			RecursionDesired: true,
		},
		Questions: []dnsmessage.Question{question},
	}
	packet, err := query.Pack()
	if err != nil {
		return err
	}

	dst := M.SocksaddrFromNetIP(dns)
	conn, err := dialer.DialUDP(ctx, dst)
	if err != nil {
		return err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return err
		}
	}
	if _, err := conn.WriteTo(packet, dst); err != nil {
		return err
	}

	var buf [4096]byte
	for {
		n, from, err := conn.ReadFrom(buf[:])
		if err != nil {
			return err
		}
		if M.SocksaddrFromNet(from).Unwrap() != dst {
			continue
		}
		var reply dnsmessage.Message
		if err := reply.Unpack(buf[:n]); err != nil {
			continue
		}
		if reply.ID != query.ID || !reply.Response || reply.OpCode != query.OpCode || len(reply.Questions) != 1 {
			continue
		}
		got := reply.Questions[0]
		if got.Type != question.Type || got.Class != question.Class ||
			!strings.EqualFold(got.Name.String(), question.Name.String()) {
			continue
		}
		if reply.Truncated || reply.RCode != dnsmessage.RCodeSuccess {
			return fmt.Errorf("DNS probe failed with response code %d (truncated=%t)", reply.RCode, reply.Truncated)
		}
		return nil
	}
}
