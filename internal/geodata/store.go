package geodata

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"proxy-selector/internal/cache"
)

const (
	maxDataSize     = 128 << 20
	downloadTimeout = time.Minute
)

type Store struct {
	mu           sync.RWMutex
	datasets     []dataset
	refreshEvery time.Duration
	dialContext  func(context.Context, string, string) (net.Conn, error)
	current      atomic.Pointer[Snapshot]
}

type DatasetStatus struct {
	Name      string
	Path      string
	UpdatedAt time.Time
	LastError string
}

type DatasetRefreshResult struct {
	Name      string
	Path      string
	UpdatedAt time.Time
	Err       error
}

type snapshotUpdate func(*Snapshot)

type dataset struct {
	name      string
	link      string
	path      string
	decode    func([]byte) (snapshotUpdate, error)
	modified  time.Time
	lastError string
}

func NewStore(dataDir string, config Config, required Requirements) (*Store, error) {
	if err := config.Validate(required); err != nil {
		return nil, err
	}
	store := &Store{refreshEvery: config.Refresh}
	addDataset := func(name, link string, decode func([]byte) (snapshotUpdate, error)) {
		store.datasets = append(store.datasets, dataset{
			name: name, link: link, path: filepath.Join(dataDir, "geodata", name+"-"+cache.Key(link)), decode: decode,
		})
	}
	if len(required.SiteGroups) != 0 {
		addDataset("geosite", config.GeoSite, func(data []byte) (snapshotUpdate, error) {
			sites, err := compileSites(data, required.SiteGroups)
			return func(snapshot *Snapshot) { snapshot.sites = sites }, err
		})
	}
	if len(required.IPCodes) != 0 {
		addDataset("geoip", config.GeoIP, func(data []byte) (snapshotUpdate, error) {
			return decodeGeoIP(data, required.IPCodes)
		})
	}
	if required.ASN {
		addDataset("asn", config.ASN, func(data []byte) (snapshotUpdate, error) {
			asn, err := readASNDB(data)
			return func(snapshot *Snapshot) { snapshot.asn = asn }, err
		})
	}
	return store, nil
}

func decodeGeoIP(data []byte, codes []string) (snapshotUpdate, error) {
	var mmdbErr error
	if bytes.Contains(data, []byte("\xab\xcd\xefMaxMind.com")) {
		var country *countryDB
		country, mmdbErr = readCountryDB(data)
		if mmdbErr == nil {
			for _, code := range codes {
				if strings.HasPrefix(code, "!") {
					return nil, fmt.Errorf("geoip code %q requires a DAT database", code)
				}
			}
			return func(snapshot *Snapshot) { snapshot.country, snapshot.ipSets = country, nil }, nil
		}
	}
	sets, err := compileIPSets(data, codes)
	if err != nil {
		return nil, errors.Join(mmdbErr, err)
	}
	return func(snapshot *Snapshot) { snapshot.country, snapshot.ipSets = nil, sets }, nil
}

func (s *Store) HasDatasets() bool {
	return len(s.datasets) != 0
}

// SetDialContext routes geodata downloads through a custom dialer instead of
// http.DefaultClient. Call before Load or Run.
func (s *Store) SetDialContext(dial func(context.Context, string, string) (net.Conn, error)) {
	s.dialContext = dial
}

func (s *Store) Snapshot() *Snapshot {
	return s.current.Load()
}

// Load validates every referenced dataset before serving requests.
func (s *Store) Load(ctx context.Context) error {
	snapshot := &Snapshot{}
	for i := range s.datasets {
		source := &s.datasets[i]
		install, modified, err := s.loadDataset(ctx, *source)
		if err != nil {
			return fmt.Errorf("load geodata.%s: %w", source.name, err)
		}
		source.modified = modified
		install(snapshot)
		slog.Info("geo data loaded", "dataset", source.name, "path", source.path)
	}
	s.current.Store(snapshot)
	return nil
}

func (s *Store) Run(ctx context.Context) {
	if s.refreshEvery == 0 {
		return
	}
	var workers sync.WaitGroup
	for i := range s.datasets {
		workers.Go(func() { s.refresh(ctx, i) })
	}
	workers.Wait()
}

func (s *Store) Status() []DatasetStatus {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]DatasetStatus, 0, len(s.datasets))
	for _, d := range s.datasets {
		out = append(out, DatasetStatus{
			Name:      d.name,
			Path:      d.path,
			UpdatedAt: d.modified,
			LastError: d.lastError,
		})
	}
	return out
}

// RefreshNow downloads, validates, caches, and atomically installs one or all datasets on demand.
func (s *Store) RefreshNow(ctx context.Context, name string) ([]DatasetRefreshResult, error) {
	s.mu.RLock()
	var indices []int
	for i, d := range s.datasets {
		if name == "" || strings.EqualFold(d.name, name) {
			indices = append(indices, i)
		}
	}
	s.mu.RUnlock()
	if name != "" && len(indices) == 0 {
		return nil, fmt.Errorf("geodata dataset %q is not configured", name)
	}
	results := make([]DatasetRefreshResult, len(indices))
	var wg sync.WaitGroup
	for pos, idx := range indices {
		wg.Go(func() {
			updated, err := s.refreshIndex(ctx, idx)
			s.mu.RLock()
			d := s.datasets[idx]
			s.mu.RUnlock()
			results[pos] = DatasetRefreshResult{
				Name:      d.name,
				Path:      d.path,
				UpdatedAt: updated,
				Err:       err,
			}
		})
	}
	wg.Wait()
	return results, nil
}

func (s *Store) refreshIndex(ctx context.Context, index int) (time.Time, error) {
	s.mu.RLock()
	source := s.datasets[index]
	s.mu.RUnlock()

	install, err := s.downloadDataset(ctx, source)
	if err != nil {
		if ctx.Err() == nil {
			s.mu.Lock()
			s.datasets[index].lastError = err.Error()
			s.mu.Unlock()
			slog.Warn("geo data refresh failed", "dataset", source.name, "error", err)
		}
		return time.Time{}, err
	}
	for {
		current := s.current.Load()
		var next Snapshot
		if current != nil {
			next = *current
		}
		install(&next)
		if s.current.CompareAndSwap(current, &next) {
			break
		}
	}
	now := time.Now()
	s.mu.Lock()
	s.datasets[index].modified = now
	s.datasets[index].lastError = ""
	s.mu.Unlock()
	slog.Info("geo data refreshed", "dataset", source.name, "path", source.path)
	return now, nil
}

func (s *Store) refresh(ctx context.Context, index int) {
	s.mu.RLock()
	modified := s.datasets[index].modified
	s.mu.RUnlock()
	delay := min(s.refreshEvery, max(0, time.Until(modified.Add(s.refreshEvery))))
	timer := time.NewTimer(delay)
	defer timer.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		_, _ = s.refreshIndex(ctx, index)
		timer.Reset(s.refreshEvery)
	}
}

func (s *Store) loadDataset(ctx context.Context, d dataset) (snapshotUpdate, time.Time, error) {
	data, modified, err := cache.Read(d.path, maxDataSize)
	if err == nil {
		var install snapshotUpdate
		install, err = d.decode(data)
		if err == nil {
			return install, modified, nil
		}
	}
	localErr := fmt.Errorf("read cached geo data %q: %w", d.path, err)
	install, err := s.downloadDataset(ctx, d)
	if err != nil {
		return nil, time.Time{}, errors.Join(localErr, err)
	}
	return install, time.Now(), nil
}

func (s *Store) downloadDataset(ctx context.Context, d dataset) (snapshotUpdate, error) {
	ctx, cancel := context.WithTimeout(ctx, downloadTimeout)
	defer cancel()
	data, err := s.fetch(ctx, d.link)
	if err != nil {
		return nil, fmt.Errorf("download geo data: %w", err)
	}
	install, err := d.decode(data)
	if err != nil {
		return nil, fmt.Errorf("validate downloaded geo data: %w", err)
	}
	if err := cache.Replace(ctx, d.path, data); err != nil {
		return nil, fmt.Errorf("replace geo data file: %w", err)
	}
	return install, nil
}

func (s *Store) fetch(ctx context.Context, link string) ([]byte, error) {
	if s.dialContext == nil {
		return cache.Download(ctx, link, maxDataSize)
	}
	transport := &http.Transport{
		DisableKeepAlives:     true,
		ForceAttemptHTTP2:     true,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		DialContext:           s.dialContext,
	}
	defer transport.CloseIdleConnections()
	return cache.DownloadWithClient(ctx, &http.Client{Transport: transport}, link, maxDataSize)
}
