package forward

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/routing"
	"proxy-selector/internal/strategy"
)

// RequestMeta carries per-request client and entry protocol metadata for access logging.
type RequestMeta struct {
	Source        netip.AddrPort
	InputProtocol string
	Username      string
	HTTPMethod    string
}

type requestMetaKey struct{}

// WithRequestMeta attaches request logging metadata to ctx.
func WithRequestMeta(ctx context.Context, meta RequestMeta) context.Context {
	return context.WithValue(ctx, requestMetaKey{}, meta)
}

// RequestMetaFromContext returns any RequestMeta attached to ctx.
func RequestMetaFromContext(ctx context.Context) RequestMeta {
	if ctx == nil {
		return RequestMeta{}
	}
	meta, _ := ctx.Value(requestMetaKey{}).(RequestMeta)
	return meta
}

// InputMeta identifies the configured proxy input bound to a Router.
type InputMeta struct {
	Type     string
	Group    int
	Internal bool
}

// RouteMeta describes the matched routing rule and selected output for a request.
type RouteMeta struct {
	RuleIndex  int
	RuleType   string
	OutputKey  string
	OutputType string
	ResolvedIP netip.Addr
}

type loggedError struct {
	err error
}

func (e loggedError) Error() string { return e.err.Error() }
func (e loggedError) Unwrap() error { return e.err }

// MarkLogged marks err as already logged so outer input handlers avoid duplicate log entries.
func MarkLogged(err error) error {
	if err == nil || IsLogged(err) {
		return err
	}
	return loggedError{err: err}
}

// IsLogged reports whether err has already been emitted to the access/auth log.
func IsLogged(err error) bool {
	var target loggedError
	return errors.As(err, &target)
}

// SourceFromAddr extracts a normalized client AddrPort from a net.Addr, unmapping IPv4-in-IPv6.
func SourceFromAddr(addr net.Addr) netip.AddrPort {
	if addr == nil {
		return netip.AddrPort{}
	}
	switch a := addr.(type) {
	case *net.TCPAddr:
		ap := a.AddrPort()
		if ap.IsValid() {
			return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
		}
	case *net.UDPAddr:
		ap := a.AddrPort()
		if ap.IsValid() {
			return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
		}
	}
	return SourceFromString(addr.String())
}

// SourceFromString parses a host:port string into a normalized AddrPort, unmapping IPv4-in-IPv6.
func SourceFromString(raw string) netip.AddrPort {
	if ap, err := netip.ParseAddrPort(raw); err == nil {
		return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
	}
	return netip.AddrPort{}
}

// SourceFromSocksaddr extracts a normalized client AddrPort from a Socksaddr.
func SourceFromSocksaddr(addr M.Socksaddr) netip.AddrPort {
	addr = addr.Unwrap()
	if addr.IsIP() {
		return netip.AddrPortFrom(addr.Addr.Unmap(), addr.Port)
	}
	return netip.AddrPort{}
}

func (r Router) isInternal() bool {
	return r.Input != nil && r.Input.Internal
}

func (r Router) appendInputAttrs(attrs []any, inputProtocol, httpMethod string) []any {
	inputType := inputProtocol
	if r.Input != nil && r.Input.Type != "" {
		inputType = r.Input.Type
	}
	if inputType != "" {
		attrs = append(attrs, "input", inputType)
	}
	if inputProtocol != "" && inputType != "" && inputProtocol != inputType {
		attrs = append(attrs, "input_protocol", inputProtocol)
	}
	if httpMethod != "" {
		attrs = append(attrs, "http_method", httpMethod)
	}
	if r.Input != nil && r.Input.Group >= 0 {
		attrs = append(attrs, "input_group", r.Input.Group)
	}
	return attrs
}

func appendSourceAttrs(attrs []any, source netip.AddrPort) []any {
	if source.IsValid() {
		attrs = append(attrs, "source_ip", source.Addr().String(), "source_port", source.Port())
	}
	return attrs
}

func (r Router) baseRequestAttrs(protocol strategy.Protocol, dst M.Socksaddr, reqMeta RequestMeta, routeMeta RouteMeta) []any {
	attrs := make([]any, 0, 24)
	attrs = r.appendInputAttrs(attrs, reqMeta.InputProtocol, reqMeta.HTTPMethod)
	attrs = append(attrs, "protocol", protocol.String())
	attrs = appendSourceAttrs(attrs, reqMeta.Source)
	if reqMeta.Username != "" {
		attrs = append(attrs, "username", reqMeta.Username)
	}
	domain := (routing.Request{Destination: dst}).Domain()
	if domain != "" {
		attrs = append(attrs, "domain", domain)
	}
	if dst.IsValid() {
		attrs = append(attrs, "destination", dst.String())
	}
	if domain == "" {
		if ip := routing.LiteralIP(dst); ip.IsValid() {
			attrs = append(attrs, "destination_ip", ip.String())
		}
	} else if routeMeta.ResolvedIP.IsValid() {
		attrs = append(attrs, "resolved_ip", routeMeta.ResolvedIP.String())
	}
	if routeMeta.RuleIndex >= 0 {
		if routeMeta.RuleType != "" {
			attrs = append(attrs, "rule", fmt.Sprintf("routers[%d]:%s", routeMeta.RuleIndex, routeMeta.RuleType))
		} else {
			attrs = append(attrs, "rule", fmt.Sprintf("routers[%d]", routeMeta.RuleIndex))
		}
	}
	if routeMeta.OutputKey != "" {
		attrs = append(attrs, "output_key", routeMeta.OutputKey)
	}
	return attrs
}

func appendNodeAttrs(attrs []any, nodes []string) []any {
	if len(nodes) == 0 {
		return attrs
	}
	if exit := nodes[len(nodes)-1]; exit != "" {
		attrs = append(attrs, "node", exit)
	}
	if len(nodes) > 1 {
		attrs = append(attrs, "detour_chain", strings.Join(nodes, " -> "))
	}
	return attrs
}

// LogAuthFailure records a failed client authentication attempt at WARN level.
func (r Router) LogAuthFailure(source netip.AddrPort, inputProtocol, httpMethod, reason string) {
	attrs := make([]any, 0, 12)
	attrs = r.appendInputAttrs(attrs, inputProtocol, httpMethod)
	attrs = appendSourceAttrs(attrs, source)
	if reason != "" {
		attrs = append(attrs, "reason", reason)
	}
	slog.Warn("proxy authentication failed", attrs...)
}

// LogDebug records an input-level diagnostic message with standard input and source attributes.
func (r Router) LogDebug(msg string, source netip.AddrPort, inputProtocol string, extra ...any) {
	if !slog.Default().Enabled(context.Background(), slog.LevelDebug) {
		return
	}
	attrs := make([]any, 0, 10+len(extra))
	attrs = r.appendInputAttrs(attrs, inputProtocol, "")
	attrs = appendSourceAttrs(attrs, source)
	attrs = append(attrs, extra...)
	slog.Debug(msg, attrs...)
}

func (r Router) logConnected(ctx context.Context, attrs []any, nodes []string, attempts int, dialDuration time.Duration) {
	level := slog.LevelInfo
	if r.isInternal() {
		level = slog.LevelDebug
	}
	if !slog.Default().Enabled(ctx, level) {
		return
	}
	fields := appendNodeAttrs(slices.Clone(attrs), nodes)
	if attempts > 1 {
		fields = append(fields, "attempts", attempts)
	}
	fields = append(fields, "dial_duration", dialDuration)
	slog.Log(ctx, level, "request connected", fields...)
}

func (r Router) logBlocked(ctx context.Context, attrs []any) {
	level := slog.LevelInfo
	if r.isInternal() {
		level = slog.LevelDebug
	}
	if !slog.Default().Enabled(ctx, level) {
		return
	}
	slog.Log(ctx, level, "request blocked", attrs...)
}

func (r Router) logFailed(ctx context.Context, attrs []any, attempts int, dialDuration time.Duration, canceled bool, err error) {
	level := slog.LevelWarn
	msg := "request failed"
	if canceled {
		level = slog.LevelDebug
		msg = "request canceled"
	} else if r.isInternal() {
		level = slog.LevelDebug
	}
	if !slog.Default().Enabled(ctx, level) {
		return
	}
	fields := slices.Clone(attrs)
	if attempts > 0 {
		fields = append(fields, "attempts", attempts)
	}
	fields = append(fields, "dial_duration", dialDuration, "error", err)
	slog.Log(ctx, level, msg, fields...)
}

func (r Router) logAttemptFailure(ctx context.Context, attrs []any, nodes []string, attempt int, duration time.Duration, err error) {
	if !slog.Default().Enabled(ctx, slog.LevelDebug) {
		return
	}
	fields := appendNodeAttrs(slices.Clone(attrs), nodes)
	fields = append(fields, "attempt", attempt, "duration", duration, "error", err)
	slog.Debug("upstream dial attempt failed", fields...)
}

type trackedConn struct {
	net.Conn
	start           time.Time
	attrs           []any
	upload          atomic.Int64
	download        atomic.Int64
	pendingUpload   atomic.Int64
	pendingDownload atomic.Int64
	closed          sync.Once
	tracker         *ConnTracker
	connID          uint64
	traffic         TrafficRecorder
	trafficKey      TrafficKey
	trafficClosed   atomic.Bool
	stopTraffic     func(time.Time)
}

func wrapTrackedConn(conn net.Conn, attrs []any) *trackedConn {
	return &trackedConn{
		Conn:  conn,
		start: time.Now(),
		attrs: attrs,
	}
}

func (c *trackedConn) attachTracker(tracker *ConnTracker, meta connectionMeta) {
	id := tracker.allocateID()
	c.tracker = tracker
	c.connID = id
	tracker.insert(activeConn{
		id:       id,
		meta:     meta,
		started:  c.start,
		upload:   &c.upload,
		download: &c.download,
		closeFn:  func() { _ = c.Close() },
	})
}

func (c *trackedConn) attachTraffic(recorder TrafficRecorder, key TrafficKey) {
	c.traffic = recorder
	c.trafficKey = key
	c.stopTraffic = recorder.Track(key, c.start, func() (int64, int64) {
		return c.pendingUpload.Swap(0), c.pendingDownload.Swap(0)
	})
}

func (c *trackedConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.download.Add(int64(n))
		c.pendingDownload.Add(int64(n))
		if c.trafficClosed.Load() && c.traffic != nil {
			if rem := c.pendingDownload.Swap(0); rem > 0 {
				c.traffic.AddDelta(c.trafficKey, 0, rem, time.Now())
			}
		}
	}
	return n, err
}

func (c *trackedConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		c.upload.Add(int64(n))
		c.pendingUpload.Add(int64(n))
		if c.trafficClosed.Load() && c.traffic != nil {
			if rem := c.pendingUpload.Swap(0); rem > 0 {
				c.traffic.AddDelta(c.trafficKey, rem, 0, time.Now())
			}
		}
	}
	return n, err
}

func (c *trackedConn) Close() error {
	err := c.Conn.Close()
	c.closed.Do(func() {
		if c.tracker != nil {
			c.tracker.unregister(c.connID)
		}
		if c.stopTraffic != nil {
			c.trafficClosed.Store(true)
			c.stopTraffic(time.Now())
		}
		if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
			fields := append(slices.Clone(c.attrs),
				"duration", time.Since(c.start),
				"upload_bytes", c.upload.Load(),
				"download_bytes", c.download.Load(),
			)
			slog.Debug("connection closed", fields...)
		}
	})
	return err
}

func (c *trackedConn) Upstream() any     { return c.Conn }
func (c *trackedConn) NetConn() net.Conn { return c.Conn }

type trackedPacketConn struct {
	net.PacketConn
	start           time.Time
	attrs           []any
	upload          atomic.Int64
	download        atomic.Int64
	pendingUpload   atomic.Int64
	pendingDownload atomic.Int64
	closed          sync.Once
	tracker         *ConnTracker
	connID          uint64
	traffic         TrafficRecorder
	trafficKey      TrafficKey
	trafficClosed   atomic.Bool
	stopTraffic     func(time.Time)
}

func wrapTrackedPacketConn(conn net.PacketConn, initialUpload int, attrs []any) *trackedPacketConn {
	wrapped := &trackedPacketConn{
		PacketConn: conn,
		start:      time.Now(),
		attrs:      attrs,
	}
	if initialUpload > 0 {
		wrapped.upload.Store(int64(initialUpload))
		wrapped.pendingUpload.Store(int64(initialUpload))
	}
	return wrapped
}

func (c *trackedPacketConn) attachTracker(tracker *ConnTracker, meta connectionMeta) {
	id := tracker.allocateID()
	c.tracker = tracker
	c.connID = id
	tracker.insert(activeConn{
		id:       id,
		meta:     meta,
		started:  c.start,
		upload:   &c.upload,
		download: &c.download,
		closeFn:  func() { _ = c.Close() },
	})
}

func (c *trackedPacketConn) attachTraffic(recorder TrafficRecorder, key TrafficKey) {
	c.traffic = recorder
	c.trafficKey = key
	c.stopTraffic = recorder.Track(key, c.start, func() (int64, int64) {
		return c.pendingUpload.Swap(0), c.pendingDownload.Swap(0)
	})
}

func (c *trackedPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	n, addr, err := c.PacketConn.ReadFrom(p)
	if n > 0 {
		c.download.Add(int64(n))
		c.pendingDownload.Add(int64(n))
		if c.trafficClosed.Load() && c.traffic != nil {
			if rem := c.pendingDownload.Swap(0); rem > 0 {
				c.traffic.AddDelta(c.trafficKey, 0, rem, time.Now())
			}
		}
	}
	return n, addr, err
}

func (c *trackedPacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	n, err := c.PacketConn.WriteTo(p, addr)
	if n > 0 {
		c.upload.Add(int64(n))
		c.pendingUpload.Add(int64(n))
		if c.trafficClosed.Load() && c.traffic != nil {
			if rem := c.pendingUpload.Swap(0); rem > 0 {
				c.traffic.AddDelta(c.trafficKey, rem, 0, time.Now())
			}
		}
	}
	return n, err
}

func (c *trackedPacketConn) Close() error {
	err := c.PacketConn.Close()
	c.closed.Do(func() {
		if c.tracker != nil {
			c.tracker.unregister(c.connID)
		}
		if c.stopTraffic != nil {
			c.trafficClosed.Store(true)
			c.stopTraffic(time.Now())
		}
		if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
			fields := append(slices.Clone(c.attrs),
				"duration", time.Since(c.start),
				"upload_bytes", c.upload.Load(),
				"download_bytes", c.download.Load(),
			)
			slog.Debug("connection closed", fields...)
		}
	})
	return err
}

func (c *trackedPacketConn) Upstream() any { return c.PacketConn }
