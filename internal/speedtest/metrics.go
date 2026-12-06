package speedtest

import (
	"math"
	"slices"
	"time"
)

const (
	minSteadyWindow   = 100 * time.Millisecond
	minFallbackWindow = 20 * time.Millisecond
)

// RTTStats summarizes multiple Ping/Pong round-trip latency samples.
type RTTStats struct {
	Samples int
	Min     time.Duration
	Avg     time.Duration
	Median  time.Duration
	P95     time.Duration
	Max     time.Duration
	Jitter  time.Duration
}

// Result contains the full latency, jitter, and bandwidth measurements of a speedtest probe.
type Result struct {
	ConnectLatency      time.Duration
	HandshakeLatency    time.Duration
	RTT                 RTTStats
	DownloadBytes       uint64
	DownloadDuration    time.Duration
	DownloadBytesPerSec uint64
	UploadBytes         uint64
	UploadDuration      time.Duration
	UploadBytesPerSec   uint64
}

// ComputeRTTStats calculates min/avg/median/p95/max and mean absolute successive jitter.
func ComputeRTTStats(samples []time.Duration) RTTStats {
	n := len(samples)
	if n == 0 {
		return RTTStats{}
	}
	var sum time.Duration
	var jitterSum time.Duration
	for i, s := range samples {
		sum += s
		if i > 0 {
			diff := s - samples[i-1]
			if diff < 0 {
				diff = -diff
			}
			jitterSum += diff
		}
	}
	sorted := slices.Clone(samples)
	slices.Sort(sorted)

	var median time.Duration
	if n%2 == 1 {
		median = sorted[n/2]
	} else {
		median = (sorted[n/2-1] + sorted[n/2]) / 2
	}

	p95Idx := int(math.Ceil(0.95*float64(n))) - 1
	if p95Idx < 0 {
		p95Idx = 0
	}
	if p95Idx >= n {
		p95Idx = n - 1
	}

	var jitter time.Duration
	if n > 1 {
		jitter = jitterSum / time.Duration(n-1)
	}
	return RTTStats{
		Samples: n,
		Min:     sorted[0],
		Avg:     sum / time.Duration(n),
		Median:  median,
		P95:     sorted[p95Idx],
		Max:     sorted[n-1],
		Jitter:  jitter,
	}
}

// steadyTracker tracks received bytes and elapsed time on the receiving side of a bulk
// transfer, discarding an initial TCP slow-start warmup period when the steady window
// is long enough to produce a stable rate.
type steadyTracker struct {
	warmup           time.Duration
	started          bool
	firstAt          time.Time
	lastAt           time.Time
	totalBytes       uint64
	steadyStarted    bool
	steadyStartAt    time.Time
	steadyStartBytes uint64
}

func newSteadyTracker(warmup time.Duration) steadyTracker {
	if warmup < 0 {
		warmup = 0
	}
	return steadyTracker{warmup: warmup}
}

func (t *steadyTracker) Add(n uint64, now time.Time) {
	if n == 0 {
		return
	}
	if !t.started {
		t.started = true
		t.firstAt = now
		t.lastAt = now
		t.totalBytes = n
		return
	}
	t.totalBytes += n
	t.lastAt = now
	if t.warmup > 0 && !t.steadyStarted && now.Sub(t.firstAt) >= t.warmup {
		t.steadyStarted = true
		t.steadyStartAt = now
		t.steadyStartBytes = t.totalBytes
	}
}

func (t *steadyTracker) RawStats(endAt time.Time) (totalBytes uint64, totalDur time.Duration, steadyBytes uint64, steadyDur time.Duration) {
	if !t.started || t.totalBytes == 0 {
		return 0, 0, 0, 0
	}
	if endAt.Before(t.lastAt) {
		endAt = t.lastAt
	}
	totalBytes = t.totalBytes
	totalDur = endAt.Sub(t.firstAt)
	if totalDur < 0 {
		totalDur = 0
	}
	if t.steadyStarted && t.totalBytes > t.steadyStartBytes {
		d := endAt.Sub(t.steadyStartAt)
		if d > 0 {
			steadyBytes = t.totalBytes - t.steadyStartBytes
			steadyDur = d
		}
	}
	return totalBytes, totalDur, steadyBytes, steadyDur
}

func (t *steadyTracker) Throughput(endAt time.Time, fallbackDur time.Duration) (bytes uint64, dur time.Duration, bytesPerSec uint64) {
	totalBytes, totalDur, steadyBytes, steadyDur := t.RawStats(endAt)
	return computeThroughput(totalBytes, totalDur, steadyBytes, steadyDur, fallbackDur)
}

func computeThroughput(totalBytes uint64, totalDur time.Duration, steadyBytes uint64, steadyDur time.Duration, fallbackDur time.Duration) (uint64, time.Duration, uint64) {
	if totalBytes == 0 {
		return 0, 0, 0
	}
	if steadyBytes > 0 && steadyDur >= minSteadyWindow {
		return steadyBytes, steadyDur, rateBytesPerSec(steadyBytes, steadyDur)
	}
	dur := totalDur
	if dur < minFallbackWindow && fallbackDur > dur {
		dur = fallbackDur
	}
	if dur <= 0 {
		dur = time.Nanosecond
	}
	return totalBytes, dur, rateBytesPerSec(totalBytes, dur)
}

func rateBytesPerSec(bytes uint64, dur time.Duration) uint64 {
	if bytes == 0 || dur <= 0 {
		return 0
	}
	rate := math.Round(float64(bytes) / dur.Seconds())
	if rate <= 0 {
		return 1
	}
	if rate >= float64(math.MaxUint64) {
		return math.MaxUint64
	}
	return uint64(rate)
}
