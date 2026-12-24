package traffic

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"proxy-selector/internal/forward"
)

const (
	maxPendingEntries  = 65536
	pruneInterval      = time.Hour
	shutdownFlushGrace = 5 * time.Second
)

var _ forward.TrafficRecorder = (*Recorder)(nil)

type activeEntry struct {
	key   forward.TrafficKey
	drain func() (int64, int64)
}

// Recorder buffers per-domain/IP byte deltas and connection counts in memory
// and periodically flushes aggregated hourly rows to SQLite.
type Recorder struct {
	cfg   Config
	store *store
	nowFn func() time.Time

	flushMu   sync.Mutex
	mu        sync.Mutex
	nextID    uint64
	active    map[uint64]activeEntry
	pending   map[bucketKey]bucketDelta
	closed    bool
	closeOnce sync.Once
	closeErr  error
}

// Open opens or initializes the SQLite database and returns a ready Recorder.
func Open(cfg Config) (*Recorder, error) {
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = DefaultFlushInterval
	}
	if cfg.RetentionDays < 0 {
		return nil, errors.New("traffic_stats.retention_days must be non-negative")
	}
	st, err := openStore(cfg.Database)
	if err != nil {
		return nil, err
	}
	return &Recorder{
		cfg:     cfg,
		store:   st,
		nowFn:   time.Now,
		active:  make(map[uint64]activeEntry),
		pending: make(map[bucketKey]bucketDelta),
	}, nil
}

// Config returns the active configuration for this recorder.
func (r *Recorder) Config() Config {
	return r.cfg
}

func (r *Recorder) now() time.Time {
	if r.nowFn != nil {
		return r.nowFn()
	}
	return time.Now()
}

// Track implements forward.TrafficRecorder.
func (r *Recorder) Track(key forward.TrafficKey, startedAt time.Time, drain func() (int64, int64)) func(time.Time) {
	if r == nil || key.Domain == "" {
		return func(time.Time) {}
	}
	if startedAt.IsZero() {
		startedAt = r.now()
	}

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return func(time.Time) {}
	}
	r.nextID++
	id := r.nextID
	r.active[id] = activeEntry{key: key, drain: drain}
	r.addPendingLocked(startedAt, key, 0, 0, 1)
	r.mu.Unlock()

	var stopOnce sync.Once
	return func(closedAt time.Time) {
		stopOnce.Do(func() {
			if closedAt.IsZero() {
				closedAt = r.now()
			}
			var up, down int64
			if drain != nil {
				up, down = drain()
			}
			r.mu.Lock()
			delete(r.active, id)
			if !r.closed && (up > 0 || down > 0) {
				r.addPendingLocked(closedAt, key, up, down, 0)
			}
			r.mu.Unlock()
		})
	}
}

// AddDelta implements forward.TrafficRecorder for late bytes observed concurrently with Close.
func (r *Recorder) AddDelta(key forward.TrafficKey, uploadBytes, downloadBytes int64, at time.Time) {
	if r == nil || key.Domain == "" || (uploadBytes <= 0 && downloadBytes <= 0) {
		return
	}
	if at.IsZero() {
		at = r.now()
	}
	r.mu.Lock()
	if !r.closed {
		r.addPendingLocked(at, key, max(0, uploadBytes), max(0, downloadBytes), 0)
	}
	r.mu.Unlock()
}

func (r *Recorder) addPendingLocked(at time.Time, key forward.TrafficKey, up, down, conns int64) {
	atUTC := at.UTC()
	bk := bucketKey{
		bucketStart: truncateHour(atUTC).Unix(),
		key:         key,
	}
	cur := r.pending[bk]
	cur.uploadBytes += up
	cur.downloadBytes += down
	cur.connections += conns
	if ts := atUTC.Unix(); ts > cur.lastSeen {
		cur.lastSeen = ts
	}
	r.pending[bk] = cur
}

// Flush drains all active connection deltas and pending records into SQLite in a single transaction.
func (r *Recorder) Flush(ctx context.Context) error {
	if r == nil {
		return nil
	}
	r.flushMu.Lock()
	defer r.flushMu.Unlock()
	return r.flushLocked(ctx, false)
}

func (r *Recorder) flushLocked(ctx context.Context, markClosed bool) error {
	now := r.now()
	r.mu.Lock()
	if r.closed && !markClosed {
		r.mu.Unlock()
		return nil
	}
	for _, entry := range r.active {
		if entry.drain == nil {
			continue
		}
		up, down := entry.drain()
		if up > 0 || down > 0 {
			r.addPendingLocked(now, entry.key, up, down, 0)
		}
	}
	if markClosed {
		r.closed = true
		clear(r.active)
	}
	if len(r.pending) == 0 {
		r.mu.Unlock()
		return nil
	}
	batch := r.pending
	r.pending = make(map[bucketKey]bucketDelta)
	r.mu.Unlock()

	if err := r.store.upsertBatch(ctx, batch); err != nil {
		// Re-queue failed batch up to a bounded cap so transient SQLite errors do not lose counts.
		r.mu.Lock()
		for k, d := range batch {
			if _, exists := r.pending[k]; !exists && len(r.pending) >= maxPendingEntries {
				continue
			}
			cur := r.pending[k]
			cur.uploadBytes += d.uploadBytes
			cur.downloadBytes += d.downloadBytes
			cur.connections += d.connections
			if d.lastSeen > cur.lastSeen {
				cur.lastSeen = d.lastSeen
			}
			r.pending[k] = cur
		}
		r.mu.Unlock()
		return err
	}
	return nil
}

// Prune removes hourly buckets older than cfg.RetentionDays.
// When RetentionDays is 0, Prune is a no-op and returns 0.
func (r *Recorder) Prune(ctx context.Context) (int64, error) {
	if r == nil || r.cfg.RetentionDays <= 0 {
		return 0, nil
	}
	r.flushMu.Lock()
	defer r.flushMu.Unlock()
	cutoff := truncateHour(r.now().UTC()).Add(-time.Duration(r.cfg.RetentionDays) * 24 * time.Hour).Unix()
	return r.store.pruneBefore(ctx, cutoff)
}

// Run periodically flushes buffered traffic deltas and prunes expired buckets until ctx is canceled.
func (r *Recorder) Run(ctx context.Context) {
	if r == nil {
		return
	}
	if r.cfg.RetentionDays > 0 {
		if deleted, err := r.Prune(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("traffic stats initial retention prune failed", "error", err)
		} else if deleted > 0 {
			slog.Info("traffic stats pruned expired records", "deleted_rows", deleted, "retention_days", r.cfg.RetentionDays)
		}
	}

	flushTicker := time.NewTicker(r.cfg.FlushInterval)
	defer flushTicker.Stop()

	var pruneCh <-chan time.Time
	if r.cfg.RetentionDays > 0 {
		pruneTicker := time.NewTicker(pruneInterval)
		defer pruneTicker.Stop()
		pruneCh = pruneTicker.C
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-flushTicker.C:
			if err := r.Flush(ctx); err != nil && ctx.Err() == nil {
				slog.Warn("traffic stats flush failed", "error", err)
			}
		case <-pruneCh:
			if deleted, err := r.Prune(ctx); err != nil && ctx.Err() == nil {
				slog.Warn("traffic stats retention prune failed", "error", err)
			} else if deleted > 0 {
				slog.Info("traffic stats pruned expired records", "deleted_rows", deleted, "retention_days", r.cfg.RetentionDays)
			}
		}
	}
}

// QueryDomains flushes latest deltas and returns aggregated traffic per domain or (domain, output_key).
func (r *Recorder) QueryDomains(ctx context.Context, q DomainsQuery) (DomainsResult, error) {
	if err := r.Flush(ctx); err != nil {
		return DomainsResult{}, err
	}
	return r.store.queryDomains(ctx, q)
}

// QueryBuckets flushes latest deltas and returns hourly or daily traffic buckets.
func (r *Recorder) QueryBuckets(ctx context.Context, q BucketsQuery) (BucketsResult, error) {
	if err := r.Flush(ctx); err != nil {
		return BucketsResult{}, err
	}
	return r.store.queryBuckets(ctx, q)
}

// Delete flushes latest deltas and removes matching rows from SQLite.
func (r *Recorder) Delete(ctx context.Context, f DeleteFilter) (int64, error) {
	if err := r.Flush(ctx); err != nil {
		return 0, err
	}
	return r.store.delete(ctx, f)
}

// Close synchronously flushes all remaining buffered data and closes the SQLite database.
func (r *Recorder) Close() error {
	if r == nil {
		return nil
	}
	r.closeOnce.Do(func() {
		r.flushMu.Lock()
		defer r.flushMu.Unlock()

		flushCtx, cancel := context.WithTimeout(context.Background(), shutdownFlushGrace)
		flushErr := r.flushLocked(flushCtx, true)
		cancel()

		closeErr := r.store.close()
		r.closeErr = errors.Join(flushErr, closeErr)
	})
	return r.closeErr
}
