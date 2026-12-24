package traffic

import (
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"proxy-selector/internal/forward"
)

func openTestRecorder(t *testing.T, dbPath string, retentionDays int) (*Recorder, *atomic.Pointer[time.Time]) {
	t.Helper()
	rec, err := Open(Config{
		Enabled:       true,
		Database:      dbPath,
		RetentionDays: retentionDays,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	clock := &atomic.Pointer[time.Time]{}
	base := time.Date(2026, 12, 21, 14, 15, 0, 0, time.UTC)
	clock.Store(&base)
	rec.nowFn = func() time.Time { return *clock.Load() }
	t.Cleanup(func() { _ = rec.Close() })
	return rec, clock
}

func TestRecorderHourlyBucketsOutputsIPsAndPersistence(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "sub", "traffic.db")
	rec, clock := openTestRecorder(t, dbPath, 30)

	// Long-lived connection crossing an hour boundary: 14:15 -> 15:20 UTC.
	var longUp, longDown atomic.Int64
	kExampleMain := forward.TrafficKey{Domain: "api.example.com", OutputKey: "main", IsIP: false}
	stopLong := rec.Track(kExampleMain, *clock.Load(), func() (int64, int64) {
		return longUp.Swap(0), longDown.Swap(0)
	})
	longUp.Add(100)
	longDown.Add(500)
	if err := rec.Flush(t.Context()); err != nil {
		t.Fatalf("first Flush error = %v", err)
	}

	// Same domain on a different output in the same hour.
	var directUp, directDown atomic.Int64
	kExampleDirect := forward.TrafficKey{Domain: "api.example.com", OutputKey: "direct", IsIP: false}
	stopDirect := rec.Track(kExampleDirect, *clock.Load(), func() (int64, int64) {
		return directUp.Swap(0), directDown.Swap(0)
	})
	directUp.Add(50)
	directDown.Add(150)
	stopDirect(clock.Load().Add(2 * time.Minute))

	// Literal IP request (e.g. TPROXY or direct IP).
	var ipUp, ipDown atomic.Int64
	kIP := forward.TrafficKey{Domain: "1.1.1.1", OutputKey: "main", IsIP: true}
	stopIP := rec.Track(kIP, *clock.Load(), func() (int64, int64) {
		return ipUp.Swap(0), ipDown.Swap(0)
	})
	ipUp.Add(40)
	ipDown.Add(80)
	stopIP(clock.Load().Add(3 * time.Minute))

	// Advance to next hour and transfer more bytes on the long-lived connection, then close.
	nextHour := time.Date(2026, 12, 21, 15, 20, 0, 0, time.UTC)
	clock.Store(&nextHour)
	longUp.Add(200)
	longDown.Add(1000)
	stopLong(nextHour)

	// Another subdomain with special LIKE characters shouldn't cross-match.
	rec.AddDelta(forward.TrafficKey{Domain: "notexample.com", OutputKey: "main"}, 10, 20, nextHour)

	// Verify per-(domain, output_key) query (QueryDomains automatically flushes).
	res, err := rec.QueryDomains(t.Context(), DomainsQuery{ByOutput: true})
	if err != nil {
		t.Fatalf("QueryDomains(by_output=true) error = %v", err)
	}
	if res.Summary.TotalEntries != 4 || res.Summary.UploadBytes != 400 || res.Summary.DownloadBytes != 1750 || res.Summary.TotalBytes != 2150 || res.Summary.Connections != 3 {
		t.Fatalf("unexpected Summary: %+v", res.Summary)
	}
	if len(res.Entries) != 4 {
		t.Fatalf("got %d entries, want 4: %+v", len(res.Entries), res.Entries)
	}
	if top := res.Entries[0]; top.Domain != "api.example.com" || top.OutputKey != "main" || top.UploadBytes != 300 || top.DownloadBytes != 1500 || top.Connections != 1 || top.IsIP {
		t.Fatalf("unexpected top entry: %+v", top)
	}

	// Verify merged-output query (ByOutput=false).
	merged, err := rec.QueryDomains(t.Context(), DomainsQuery{ByOutput: false})
	if err != nil {
		t.Fatalf("QueryDomains(by_output=false) error = %v", err)
	}
	if merged.Summary.TotalEntries != 3 || merged.Entries[0].Domain != "api.example.com" || merged.Entries[0].OutputKey != "" ||
		merged.Entries[0].UploadBytes != 350 || merged.Entries[0].DownloadBytes != 1650 || merged.Entries[0].Connections != 2 {
		t.Fatalf("unexpected merged result: %+v", merged)
	}

	// Verify suffix filter matches api.example.com but NOT notexample.com or 1.1.1.1.
	bySuffix, err := rec.QueryDomains(t.Context(), DomainsQuery{ByOutput: false, Suffix: "Example.COM."})
	if err != nil {
		t.Fatalf("QueryDomains(suffix) error = %v", err)
	}
	if len(bySuffix.Entries) != 1 || bySuffix.Entries[0].Domain != "api.example.com" {
		t.Fatalf("unexpected suffix result: %+v", bySuffix.Entries)
	}

	// Verify target_type filter (domain vs ip).
	ipsOnly, err := rec.QueryDomains(t.Context(), DomainsQuery{ByOutput: true, TargetType: "ip"})
	if err != nil {
		t.Fatalf("QueryDomains(ip) error = %v", err)
	}
	if len(ipsOnly.Entries) != 1 || ipsOnly.Entries[0].Domain != "1.1.1.1" || !ipsOnly.Entries[0].IsIP {
		t.Fatalf("unexpected ip-only result: %+v", ipsOnly.Entries)
	}

	// Verify hourly buckets for api.example.com / main split bytes across 14:00 and 15:00 while counting 1 connection in 14:00.
	buckets, err := rec.QueryBuckets(t.Context(), BucketsQuery{
		Domain:      "api.example.com",
		OutputKey:   "main",
		Granularity: "hour",
	})
	if err != nil {
		t.Fatalf("QueryBuckets(hour) error = %v", err)
	}
	if len(buckets.Buckets) != 2 {
		t.Fatalf("got %d hourly buckets, want 2: %+v", len(buckets.Buckets), buckets.Buckets)
	}
	if b0 := buckets.Buckets[0]; !b0.BucketStart.Equal(time.Date(2026, 12, 21, 14, 0, 0, 0, time.UTC)) || b0.UploadBytes != 100 || b0.DownloadBytes != 500 || b0.Connections != 1 {
		t.Fatalf("unexpected first hour bucket: %+v", b0)
	}
	if b1 := buckets.Buckets[1]; !b1.BucketStart.Equal(time.Date(2026, 12, 21, 15, 0, 0, 0, time.UTC)) || b1.UploadBytes != 200 || b1.DownloadBytes != 1000 || b1.Connections != 0 {
		t.Fatalf("unexpected second hour bucket: %+v", b1)
	}

	// Verify pagination keeps full summary while slicing entries.
	paged, err := rec.QueryDomains(t.Context(), DomainsQuery{ByOutput: true, Sort: "domain", Limit: 2, Offset: 1})
	if err != nil {
		t.Fatalf("QueryDomains(paged) error = %v", err)
	}
	if paged.Summary.TotalEntries != 4 || len(paged.Entries) != 2 {
		t.Fatalf("unexpected paged result: summary=%+v entries=%+v", paged.Summary, paged.Entries)
	}

	// Close and reopen to verify persistence across process restarts.
	if err := rec.Close(); err != nil {
		t.Fatalf("Close error = %v", err)
	}
	reopened, err := Open(Config{Enabled: true, Database: dbPath, RetentionDays: 30, FlushInterval: time.Hour})
	if err != nil {
		t.Fatalf("reopen error = %v", err)
	}
	defer reopened.Close()

	afterRestart, err := reopened.QueryDomains(t.Context(), DomainsQuery{ByOutput: true})
	if err != nil {
		t.Fatalf("QueryDomains after restart error = %v", err)
	}
	if afterRestart.Summary.TotalBytes != 2150 || afterRestart.Summary.TotalEntries != 4 {
		t.Fatalf("unexpected summary after restart: %+v", afterRestart.Summary)
	}
}

func TestQueryBucketsDailyTimezoneAndRetentionPruneDelete(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "traffic.db")
	rec, clock := openTestRecorder(t, dbPath, 7)

	// In UTC+8 (+28800s):
	//   2026-12-20 15:00 UTC == 2026-12-20 23:00+08:00 (day 1)
	//   2026-12-20 16:00 UTC == 2026-12-21 00:00+08:00 (day 2)
	//   2026-12-10 00:00 UTC == 11 days earlier (expired under 7d retention)
	tOld := time.Date(2026, 12, 10, 0, 30, 0, 0, time.UTC)
	tDay1 := time.Date(2026, 12, 20, 15, 30, 0, 0, time.UTC)
	tDay2 := time.Date(2026, 12, 20, 16, 30, 0, 0, time.UTC)

	key := forward.TrafficKey{Domain: "video.example.com", OutputKey: "main"}
	rec.AddDelta(key, 10, 100, tOld)
	rec.AddDelta(key, 20, 200, tDay1)
	rec.AddDelta(key, 30, 300, tDay2)
	if err := rec.Flush(t.Context()); err != nil {
		t.Fatalf("Flush error = %v", err)
	}

	// Daily buckets in UTC+8 split tDay1 and tDay2 into two distinct local days.
	since := tDay1
	daily, err := rec.QueryBuckets(t.Context(), BucketsQuery{
		Since:          &since,
		Granularity:    "day",
		TZOffsetSecond: 8 * 3600,
	})
	if err != nil {
		t.Fatalf("QueryBuckets(day, UTC+8) error = %v", err)
	}
	if len(daily.Buckets) != 2 {
		t.Fatalf("got %d daily buckets, want 2: %+v", len(daily.Buckets), daily.Buckets)
	}
	wantDay1 := time.Date(2026, 12, 19, 16, 0, 0, 0, time.UTC) // 2026-12-20 00:00+08:00
	wantDay2 := time.Date(2026, 12, 20, 16, 0, 0, 0, time.UTC) // 2026-12-21 00:00+08:00
	if !daily.Buckets[0].BucketStart.Equal(wantDay1) || daily.Buckets[0].DownloadBytes != 200 {
		t.Fatalf("unexpected day 1 bucket: %+v (want %v)", daily.Buckets[0], wantDay1)
	}
	if !daily.Buckets[1].BucketStart.Equal(wantDay2) || daily.Buckets[1].DownloadBytes != 300 {
		t.Fatalf("unexpected day 2 bucket: %+v (want %v)", daily.Buckets[1], wantDay2)
	}

	// Retention prune at 2026-12-21 14:00 UTC deletes tOld (2026-12-10) and preserves tDay1/tDay2.
	now := time.Date(2026, 12, 21, 14, 0, 0, 0, time.UTC)
	clock.Store(&now)
	pruned, err := rec.Prune(t.Context())
	if err != nil || pruned != 1 {
		t.Fatalf("Prune() = %d, %v; want 1, nil", pruned, err)
	}

	// Targeted delete rejects empty filter and invalid all+filter combo.
	if _, err := rec.Delete(t.Context(), DeleteFilter{}); !errors.Is(err, ErrInvalidQuery) {
		t.Fatalf("Delete(empty) err = %v, want ErrInvalidQuery", err)
	}
	if _, err := rec.Delete(t.Context(), DeleteFilter{All: true, Domain: "video.example.com"}); !errors.Is(err, ErrInvalidQuery) {
		t.Fatalf("Delete(all+domain) err = %v, want ErrInvalidQuery", err)
	}

	// Delete before tDay2 removes tDay1 only.
	deleted, err := rec.Delete(t.Context(), DeleteFilter{Before: &tDay2})
	if err != nil || deleted != 1 {
		t.Fatalf("Delete(before) = %d, %v; want 1, nil", deleted, err)
	}
	// Delete all removes remaining tDay2.
	deleted, err = rec.Delete(t.Context(), DeleteFilter{All: true})
	if err != nil || deleted != 1 {
		t.Fatalf("Delete(all) = %d, %v; want 1, nil", deleted, err)
	}
}

func TestRecorderConcurrentTrackingAndFlush(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "concurrent.db")
	rec, _ := openTestRecorder(t, dbPath, 0)

	const workers = 16
	const iterations = 50
	const chunkUp = 17
	const chunkDown = 29

	var wg sync.WaitGroup
	stopFlush := make(chan struct{})
	wg.Go(func() {
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopFlush:
				return
			case <-ticker.C:
				_ = rec.Flush(t.Context())
			}
		}
	})

	var producers sync.WaitGroup
	for i := range workers {
		producers.Go(func() {
			key := forward.TrafficKey{Domain: "stress.example.com", OutputKey: "main"}
			if i%2 == 1 {
				key.OutputKey = "backup"
			}
			for range iterations {
				var up, down atomic.Int64
				stop := rec.Track(key, time.Now(), func() (int64, int64) {
					return up.Swap(0), down.Swap(0)
				})
				up.Add(chunkUp)
				down.Add(chunkDown)
				stop(time.Now())
			}
		})
	}
	producers.Wait()
	close(stopFlush)
	wg.Wait()

	res, err := rec.QueryDomains(t.Context(), DomainsQuery{ByOutput: false})
	if err != nil {
		t.Fatalf("QueryDomains error = %v", err)
	}
	wantConns := int64(workers * iterations)
	wantUp := wantConns * chunkUp
	wantDown := wantConns * chunkDown
	if res.Summary.Connections != wantConns || res.Summary.UploadBytes != wantUp || res.Summary.DownloadBytes != wantDown {
		t.Fatalf("concurrent summary = %+v, want conns=%d up=%d down=%d", res.Summary, wantConns, wantUp, wantDown)
	}
}
