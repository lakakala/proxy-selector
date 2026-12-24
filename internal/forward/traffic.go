package forward

import (
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/routing"
)

// TrafficKey identifies a target domain (or literal IP) and matched output key
// for persistent traffic accounting.
type TrafficKey struct {
	Domain    string
	OutputKey string
	IsIP      bool
}

// TrafficRecorder collects per-domain/IP traffic statistics from forwarded connections.
// Implementations must be safe for concurrent use.
type TrafficRecorder interface {
	// Track registers a newly established connection and records one connection count.
	// The provided drain callback atomically extracts unflushed (upload, download) byte deltas.
	// The returned stop callback must be invoked once when the connection closes.
	Track(key TrafficKey, startedAt time.Time, drain func() (uploadBytes, downloadBytes int64)) (stop func(closedAt time.Time))

	// AddDelta records residual bytes observed after a connection's stop callback has run.
	AddDelta(key TrafficKey, uploadBytes, downloadBytes int64, at time.Time)
}

func buildTrafficKey(dst M.Socksaddr, routeMeta RouteMeta) (TrafficKey, bool) {
	if domain := (routing.Request{Destination: dst}).Domain(); domain != "" {
		return TrafficKey{
			Domain:    domain,
			OutputKey: routeMeta.OutputKey,
			IsIP:      false,
		}, true
	}
	if ip := routing.LiteralIP(dst); ip.IsValid() {
		return TrafficKey{
			Domain:    ip.String(),
			OutputKey: routeMeta.OutputKey,
			IsIP:      true,
		}, true
	}
	return TrafficKey{}, false
}
