package geodata

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxmind/mmdbwriter/mmdbtype"

	"proxy-selector/internal/cache"
)

func TestStoreBootstrapsAndKeepsValidSnapshotOnRefreshFailure(t *testing.T) {
	initial := namedSet("TEST", siteRecord(3, "first.test"))
	invalid := namedSet("OTHER", siteRecord(3, "bad.test"))
	updated := namedSet("TEST", siteRecord(3, "updated.test"))
	var payload atomic.Pointer[[]byte]
	payload.Store(&initial)
	requests := make(chan *[]byte, 16)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		data := payload.Load()
		_, _ = w.Write(*data)
		select {
		case requests <- data:
		default:
		}
	}))
	t.Cleanup(server.Close)

	dataDir := t.TempDir()
	path := filepath.Join(dataDir, "geodata", "geosite-"+cache.Key(server.URL))
	store, err := NewStore(
		dataDir,
		Config{GeoSite: server.URL, Refresh: 20 * time.Millisecond},
		Requirements{SiteGroups: []string{"test"}},
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	if err := store.Load(ctx); err != nil {
		t.Fatal(err)
	}
	first := store.Snapshot()
	if !first.MatchSite("test", "first.test", false) {
		t.Fatal("initial download did not supply the GeoSite set")
	}
	checkFile := func(want []byte) {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(data, want) {
			t.Fatalf("cached geo data = %x, %v, want %x", data, err, want)
		}
	}
	checkFile(initial)

	payload.Store(&invalid)
	var workers sync.WaitGroup
	workers.Go(func() { store.Run(ctx) })
	workers.Go(func() {
		for ctx.Err() == nil {
			snapshot := store.Snapshot()
			if snapshot.MatchSite("test", "first.test", false) == snapshot.MatchSite("test", "updated.test", false) {
				t.Error("a single snapshot had inconsistent GeoSite records")
				return
			}
			runtime.Gosched()
		}
	})
	defer func() {
		cancel()
		workers.Wait()
	}()

	// The second bad response can only be requested after the first failed
	// update was processed by the same dataset worker.
	for failed := 0; failed < 2; {
		select {
		case <-ctx.Done():
			t.Fatal("refresh did not retry the bad download")
		case served := <-requests:
			if served == &invalid {
				failed++
			}
		}
	}
	if store.Snapshot() != first {
		t.Fatal("invalid update replaced the snapshot")
	}
	checkFile(initial)

	payload.Store(&updated)
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for !store.Snapshot().MatchSite("test", "updated.test", false) {
		select {
		case <-ctx.Done():
			t.Fatal("valid update did not replace the snapshot")
		case <-ticker.C:
		}
	}
	checkFile(updated)
	if !first.MatchSite("test", "first.test", false) || first.MatchSite("test", "updated.test", false) {
		t.Fatal("refresh changed an already acquired snapshot")
	}
}

func TestStoreRejectsMissingRequiredSet(t *testing.T) {
	data := namedSet("other")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(data) }))
	t.Cleanup(server.Close)
	dataDir := t.TempDir()
	store, err := NewStore(dataDir, Config{GeoIP: server.URL}, Requirements{IPCodes: []string{"cn"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Load(t.Context()); err == nil || !strings.Contains(err.Error(), `DAT set "cn" is missing`) {
		t.Fatalf("load error = %v", err)
	}
	if store.Snapshot() != nil {
		t.Fatal("failed load published geo data")
	}
	if _, err := os.Stat(filepath.Join(dataDir, "geodata")); !os.IsNotExist(err) {
		t.Fatalf("invalid download created cached data: %v", err)
	}
}

func TestStoreRefreshesExpiredCacheAfterRestart(t *testing.T) {
	initial := namedSet("TEST", siteRecord(3, "first.test"))
	updated := namedSet("TEST", siteRecord(3, "updated.test"))
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			_, _ = w.Write(initial)
			return
		}
		_, _ = w.Write(updated)
	}))
	t.Cleanup(server.Close)
	dataDir := t.TempDir()
	config := Config{GeoSite: server.URL, Refresh: DefaultRefresh}
	required := Requirements{SiteGroups: []string{"test"}}
	load := func() *Store {
		t.Helper()
		store, err := NewStore(dataDir, config, required)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Load(t.Context()); err != nil {
			t.Fatal(err)
		}
		return store
	}
	load()
	path := filepath.Join(dataDir, "geodata", "geosite-"+cache.Key(server.URL))
	longAgo := time.Now().Add(-2 * DefaultRefresh)
	if err := os.Chtimes(path, longAgo, longAgo); err != nil {
		t.Fatal(err)
	}
	store := load()
	if requests.Load() != 1 || !store.Snapshot().MatchSite("test", "first.test", false) {
		t.Fatal("restart did not use the expired but valid cache before fetching")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	var worker sync.WaitGroup
	worker.Go(func() { store.Run(ctx) })
	defer func() {
		cancel()
		worker.Wait()
	}()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for !store.Snapshot().MatchSite("test", "updated.test", false) {
		select {
		case <-ctx.Done():
			t.Fatal("expired cache did not refresh immediately")
		case <-ticker.C:
		}
	}
	if requests.Load() != 2 {
		t.Fatalf("got %d requests, want one initial and one background download", requests.Load())
	}
}

func TestStoreDetectsGeoIPFormatsFromExtensionlessURLs(t *testing.T) {
	dat := namedSet("CN", cidrRecord(netip.MustParsePrefix("203.0.113.0/24")))
	mmdb := testMMDB(t, "GeoLite2-Country", map[string]mmdbtype.DataType{
		"192.0.2.0/24": mmdbtype.Map{"country": mmdbtype.Map{"iso_code": mmdbtype.String("CN")}},
	})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Query().Get("version") == "2" {
			_, _ = w.Write(mmdb)
			return
		}
		_, _ = w.Write(dat)
	}))
	t.Cleanup(server.Close)
	dataDir := t.TempDir()
	for _, tt := range []struct{ version, inside, outside string }{
		{"1", "203.0.113.1", "192.0.2.1"},
		{"2", "192.0.2.1", "203.0.113.1"},
	} {
		link := server.URL + "/ip?version=" + tt.version
		store, err := NewStore(dataDir, Config{GeoIP: link}, Requirements{IPCodes: []string{"cn"}})
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Load(t.Context()); err != nil {
			t.Fatal(err)
		}
		snapshot := store.Snapshot()
		if !snapshot.MatchGeoIP([]string{"cn"}, netip.MustParseAddr(tt.inside)) ||
			snapshot.MatchGeoIP([]string{"cn"}, netip.MustParseAddr(tt.outside)) {
			t.Fatalf("geoip for version %s used the wrong dataset", tt.version)
		}
	}
	store, err := NewStore(dataDir, Config{GeoIP: server.URL + "/ip?version=2"}, Requirements{IPCodes: []string{"!cn"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Load(t.Context()); err == nil || !strings.Contains(err.Error(), "requires a DAT database") {
		t.Fatalf("inverse MMDB rule error = %v", err)
	}
}

func TestStoreUsesCustomDialContextAndDoesNotFallback(t *testing.T) {
	// Ensure custom DialContext ignores system HTTP_PROXY.
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("http_proxy", "http://127.0.0.1:1")

	initial := namedSet("TEST", siteRecord(3, "first.test"))
	updated := namedSet("TEST", siteRecord(3, "updated.test"))
	var payload atomic.Pointer[[]byte]
	payload.Store(&initial)

	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/start" {
			_, port, _ := net.SplitHostPort(strings.TrimPrefix(server.URL, "http://"))
			http.Redirect(w, req, "http://redirected.invalid:"+port+"/final", http.StatusFound)
			return
		}
		_, _ = w.Write(*payload.Load())
	}))
	t.Cleanup(server.Close)
	serverAddr := strings.TrimPrefix(server.URL, "http://")
	_, serverPort, err := net.SplitHostPort(serverAddr)
	if err != nil {
		t.Fatal(err)
	}

	var dialedMu sync.Mutex
	var dialed []string
	var failDial atomic.Bool
	dialErr := errors.New("proxy dial failed")
	customDial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		dialedMu.Lock()
		dialed = append(dialed, addr)
		dialedMu.Unlock()
		if failDial.Load() {
			return nil, dialErr
		}
		return (&net.Dialer{}).DialContext(ctx, network, serverAddr)
	}

	link := "http://initial.invalid:" + serverPort + "/start"
	dataDir := t.TempDir()

	// When custom dial fails without cache, Load must fail and not fall back to direct.
	failDial.Store(true)
	store, err := NewStore(dataDir, Config{GeoSite: link, Refresh: 20 * time.Millisecond}, Requirements{SiteGroups: []string{"test"}})
	if err != nil {
		t.Fatal(err)
	}
	store.SetDialContext(customDial)
	if err := store.Load(t.Context()); !errors.Is(err, dialErr) {
		t.Fatalf("Load with failing dial = %v, want %v", err, dialErr)
	}

	// Succeed via custom dial (including 302 redirect to another unresolvable domain).
	failDial.Store(false)
	dialedMu.Lock()
	dialed = nil
	dialedMu.Unlock()
	if err := store.Load(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !store.Snapshot().MatchSite("test", "first.test", false) {
		t.Fatal("initial custom-dialed download did not load GeoSite")
	}
	dialedMu.Lock()
	gotDialed := append([]string(nil), dialed...)
	dialedMu.Unlock()
	if len(gotDialed) < 2 || gotDialed[0] != "initial.invalid:"+serverPort || gotDialed[1] != "redirected.invalid:"+serverPort {
		t.Fatalf("custom dial targets = %v, want initial and redirected hosts", gotDialed)
	}

	// Background refresh also uses custom dial.
	payload.Store(&updated)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	var worker sync.WaitGroup
	worker.Go(func() { store.Run(ctx) })
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for !store.Snapshot().MatchSite("test", "updated.test", false) {
		select {
		case <-ctx.Done():
			cancel()
			worker.Wait()
			t.Fatal("background refresh did not update via custom dialer")
		case <-ticker.C:
		}
	}
	cancel()
	worker.Wait()

	// Restart with valid cache must not dial even if the proxy is down.
	failDial.Store(true)
	var restartDials atomic.Int32
	restarted, err := NewStore(dataDir, Config{GeoSite: link, Refresh: time.Hour}, Requirements{SiteGroups: []string{"test"}})
	if err != nil {
		t.Fatal(err)
	}
	restarted.SetDialContext(func(ctx context.Context, network, addr string) (net.Conn, error) {
		restartDials.Add(1)
		return nil, dialErr
	})
	if err := restarted.Load(t.Context()); err != nil {
		t.Fatalf("restart with valid cache failed: %v", err)
	}
	if restartDials.Load() != 0 || !restarted.Snapshot().MatchSite("test", "updated.test", false) {
		t.Fatalf("restart dials = %d, matched = %v, want 0 dials and cached data", restartDials.Load(), restarted.Snapshot().MatchSite("test", "updated.test", false))
	}
}
