package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	readHeaderTimeout = 5 * time.Second
	shutdownGrace     = time.Second
	staleDialTimeout  = 200 * time.Millisecond
)

type Server struct {
	socketPath string
	listener   net.Listener
	httpServer *http.Server
	backend    Backend

	closeOnce sync.Once
	closeErr  error
}

// Listen prepares and binds the local Unix Domain Socket control server.
func Listen(ctx context.Context, socketPath string, backend Backend) (*Server, error) {
	if backend == nil {
		return nil, errors.New("control server requires a backend")
	}
	socketPath = filepath.Clean(strings.TrimSpace(socketPath))
	if err := ValidateSocketPath(socketPath); err != nil {
		return nil, err
	}
	if err := prepareSocketPath(socketPath); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(socketPath), 0o750); err != nil {
		return nil, fmt.Errorf("create control socket directory: %w", err)
	}
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "unix", socketPath)
	if err != nil {
		return nil, fmt.Errorf("listen control unix socket %q: %w", socketPath, err)
	}
	if err := os.Chmod(socketPath, 0o660); err != nil {
		_ = listener.Close()
		_ = os.Remove(socketPath)
		return nil, fmt.Errorf("chmod control unix socket %q: %w", socketPath, err)
	}

	s := &Server{
		socketPath: socketPath,
		listener:   listener,
		backend:    backend,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/status", s.handleStatus)
	mux.HandleFunc("GET /api/v1/outputs", s.handleOutputs)
	mux.HandleFunc("GET /api/v1/nodes", s.handleNodes)
	mux.HandleFunc("GET /api/v1/outputs/{key}/nodes", s.handleOutputNodes)
	mux.HandleFunc("POST /api/v1/probe", s.handleProbe)
	mux.HandleFunc("POST /api/v1/refresh/subscriptions", s.handleRefreshSubscriptions)
	mux.HandleFunc("POST /api/v1/refresh/geodata", s.handleRefreshGeodata)
	mux.HandleFunc("GET /api/v1/connections", s.handleConnections)
	mux.HandleFunc("DELETE /api/v1/connections/{id}", s.handleCloseConnection)
	mux.HandleFunc("DELETE /api/v1/connections", s.handleCloseConnections)
	mux.HandleFunc("GET /api/v1/traffic/domains", s.handleTrafficDomains)
	mux.HandleFunc("GET /api/v1/traffic/buckets", s.handleTrafficBuckets)
	mux.HandleFunc("DELETE /api/v1/traffic", s.handleDeleteTraffic)

	s.httpServer = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: readHeaderTimeout,
	}
	return s, nil
}

func prepareSocketPath(socketPath string) error {
	info, err := os.Lstat(socketPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("stat control socket %q: %w", socketPath, err)
	}
	if info.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("control socket path %q already exists and is not a Unix socket", socketPath)
	}
	conn, err := net.DialTimeout("unix", socketPath, staleDialTimeout)
	if err == nil {
		_ = conn.Close()
		return fmt.Errorf("control socket %q is already in use", socketPath)
	}
	if err := os.Remove(socketPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove stale control socket %q: %w", socketPath, err)
	}
	return nil
}

func (s *Server) SocketPath() string {
	return s.socketPath
}

func (s *Server) Serve(ctx context.Context) error {
	s.httpServer.BaseContext = func(net.Listener) context.Context { return ctx }
	stop := context.AfterFunc(ctx, func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownGrace)
		defer cancel()
		_ = s.httpServer.Shutdown(shutdownCtx)
		_ = s.Close()
	})
	defer func() {
		stop()
		_ = s.Close()
	}()
	err := s.httpServer.Serve(s.listener)
	if ctx.Err() != nil || errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (s *Server) Close() error {
	s.closeOnce.Do(func() {
		var errClose, errListener, errRemove error
		if s.httpServer != nil {
			errClose = s.httpServer.Close()
		}
		if s.listener != nil {
			errListener = s.listener.Close()
			if errors.Is(errListener, net.ErrClosed) {
				errListener = nil
			}
		}
		if s.socketPath != "" {
			errRemove = os.Remove(s.socketPath)
			if errors.Is(errRemove, os.ErrNotExist) {
				errRemove = nil
			}
		}
		s.closeErr = errors.Join(errClose, errListener, errRemove)
	})
	return s.closeErr
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.backend.Status(r.Context()))
}

func (s *Server) handleOutputs(w http.ResponseWriter, r *http.Request) {
	outputs := s.backend.Outputs(r.Context())
	if outputs == nil {
		outputs = []OutputStatus{}
	}
	writeJSON(w, http.StatusOK, OutputsResponse{Outputs: outputs})
}

func (s *Server) handleNodes(w http.ResponseWriter, r *http.Request) {
	outputKey := strings.TrimSpace(r.URL.Query().Get("output"))
	includeHistory, err := parseBoolParam(r.URL.Query().Get("history"))
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid history parameter: %w", err))
		return
	}
	s.serveNodes(w, r, outputKey, includeHistory)
}

func (s *Server) handleOutputNodes(w http.ResponseWriter, r *http.Request) {
	outputKey := strings.TrimSpace(r.PathValue("key"))
	includeHistory, err := parseBoolParam(r.URL.Query().Get("history"))
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid history parameter: %w", err))
		return
	}
	s.serveNodes(w, r, outputKey, includeHistory)
}

func (s *Server) serveNodes(w http.ResponseWriter, r *http.Request, outputKey string, includeHistory bool) {
	nodes, err := s.backend.Nodes(r.Context(), outputKey, includeHistory)
	if err != nil {
		writeBackendError(w, err)
		return
	}
	if nodes == nil {
		nodes = []NodeStatus{}
	}
	writeJSON(w, http.StatusOK, NodesResponse{OutputKey: outputKey, Nodes: nodes})
}

func (s *Server) handleProbe(w http.ResponseWriter, r *http.Request) {
	outputKey := strings.TrimSpace(r.URL.Query().Get("output"))
	wait, err := parseBoolParam(r.URL.Query().Get("wait"))
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid wait parameter: %w", err))
		return
	}
	results, err := s.backend.Probe(r.Context(), outputKey, wait)
	if err != nil {
		writeBackendError(w, err)
		return
	}
	if results == nil {
		results = []OutputProbeTriggerResult{}
	}
	writeJSON(w, http.StatusOK, ProbeResponse{Results: results})
}

func (s *Server) handleRefreshSubscriptions(w http.ResponseWriter, r *http.Request) {
	outputKey := strings.TrimSpace(r.URL.Query().Get("output"))
	results, err := s.backend.RefreshSubscriptions(r.Context(), outputKey)
	if err != nil {
		writeBackendError(w, err)
		return
	}
	if results == nil {
		results = []SubscriptionRefreshResult{}
	}
	writeJSON(w, http.StatusOK, SubscriptionRefreshResponse{Results: results})
}

func (s *Server) handleRefreshGeodata(w http.ResponseWriter, r *http.Request) {
	dataset := strings.TrimSpace(r.URL.Query().Get("dataset"))
	results, err := s.backend.RefreshGeodata(r.Context(), dataset)
	if err != nil {
		writeBackendError(w, err)
		return
	}
	if results == nil {
		results = []GeodataRefreshResult{}
	}
	writeJSON(w, http.StatusOK, GeodataRefreshResponse{Results: results})
}

func parseConnectionFilter(r *http.Request) ConnectionFilter {
	q := r.URL.Query()
	return ConnectionFilter{
		Protocol:  strings.TrimSpace(q.Get("protocol")),
		Input:     strings.TrimSpace(q.Get("input")),
		OutputKey: strings.TrimSpace(q.Get("output")),
		Node:      strings.TrimSpace(q.Get("node")),
		SourceIP:  strings.TrimSpace(q.Get("source_ip")),
		Domain:    strings.TrimSpace(q.Get("domain")),
	}
}

func (s *Server) handleConnections(w http.ResponseWriter, r *http.Request) {
	conns := s.backend.Connections(r.Context(), parseConnectionFilter(r))
	if conns == nil {
		conns = []ConnectionInfo{}
	}
	writeJSON(w, http.StatusOK, ConnectionsResponse{Total: len(conns), Connections: conns})
}

func (s *Server) handleCloseConnection(w http.ResponseWriter, r *http.Request) {
	rawID := strings.TrimSpace(r.PathValue("id"))
	id, err := strconv.ParseUint(rawID, 10, 64)
	if err != nil || id == 0 {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid connection id %q", rawID))
		return
	}
	if !s.backend.CloseConnection(r.Context(), id) {
		writeError(w, http.StatusNotFound, fmt.Errorf("connection %d not found", id))
		return
	}
	writeJSON(w, http.StatusOK, CloseConnectionsResponse{Closed: 1, IDs: []uint64{id}})
}

func (s *Server) handleCloseConnections(w http.ResponseWriter, r *http.Request) {
	all, err := parseBoolParam(r.URL.Query().Get("all"))
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid all parameter: %w", err))
		return
	}
	filter := parseConnectionFilter(r)
	if !all && filter.IsEmpty() {
		writeError(w, http.StatusBadRequest, errors.New("specify all=true or at least one connection filter"))
		return
	}
	ids := s.backend.CloseConnections(r.Context(), filter)
	if ids == nil {
		ids = []uint64{}
	}
	writeJSON(w, http.StatusOK, CloseConnectionsResponse{Closed: len(ids), IDs: ids})
}

func (s *Server) handleTrafficDomains(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	since, err := parseTimeParam(q.Get("since"))
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid since parameter: %w", err))
		return
	}
	until, err := parseTimeParam(q.Get("until"))
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid until parameter: %w", err))
		return
	}
	byOutput, err := parseBoolDefault(q.Get("by_output"), true)
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid by_output parameter: %w", err))
		return
	}
	limit, err := parseIntDefault(q.Get("limit"), 50)
	if err != nil || limit < 0 {
		writeError(w, http.StatusBadRequest, errors.New("limit must be a non-negative integer"))
		return
	}
	offset, err := parseIntDefault(q.Get("offset"), 0)
	if err != nil || offset < 0 {
		writeError(w, http.StatusBadRequest, errors.New("offset must be a non-negative integer"))
		return
	}

	resp, err := s.backend.TrafficDomains(r.Context(), TrafficDomainsQuery{
		Since:      since,
		Until:      until,
		Domain:     strings.TrimSpace(q.Get("domain")),
		Suffix:     strings.TrimSpace(q.Get("suffix")),
		OutputKey:  strings.TrimSpace(q.Get("output")),
		TargetType: strings.TrimSpace(q.Get("target_type")),
		ByOutput:   byOutput,
		Sort:       strings.TrimSpace(q.Get("sort")),
		Limit:      limit,
		Offset:     offset,
	})
	if err != nil {
		writeBackendError(w, err)
		return
	}
	if resp.Entries == nil {
		resp.Entries = []DomainTrafficEntry{}
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleTrafficBuckets(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	since, err := parseTimeParam(q.Get("since"))
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid since parameter: %w", err))
		return
	}
	until, err := parseTimeParam(q.Get("until"))
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid until parameter: %w", err))
		return
	}
	tzOffset, err := parseIntDefault(q.Get("tz_offset"), 0)
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid tz_offset parameter: %w", err))
		return
	}

	resp, err := s.backend.TrafficBuckets(r.Context(), TrafficBucketsQuery{
		Since:          since,
		Until:          until,
		Domain:         strings.TrimSpace(q.Get("domain")),
		Suffix:         strings.TrimSpace(q.Get("suffix")),
		OutputKey:      strings.TrimSpace(q.Get("output")),
		TargetType:     strings.TrimSpace(q.Get("target_type")),
		Granularity:    strings.TrimSpace(q.Get("granularity")),
		TZOffsetSecond: tzOffset,
	})
	if err != nil {
		writeBackendError(w, err)
		return
	}
	if resp.Buckets == nil {
		resp.Buckets = []TrafficBucketEntry{}
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleDeleteTraffic(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	all, err := parseBoolParam(q.Get("all"))
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid all parameter: %w", err))
		return
	}
	before, err := parseTimeParam(q.Get("before"))
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid before parameter: %w", err))
		return
	}
	filter := TrafficDeleteFilter{
		Before:    before,
		Domain:    strings.TrimSpace(q.Get("domain")),
		OutputKey: strings.TrimSpace(q.Get("output")),
		All:       all,
	}
	if all && filter.HasFilter() {
		writeError(w, http.StatusBadRequest, errors.New("all=true cannot be combined with before, domain, or output filters"))
		return
	}
	if !all && !filter.HasFilter() {
		writeError(w, http.StatusBadRequest, errors.New("specify all=true or at least one of before, domain, or output"))
		return
	}
	resp, err := s.backend.DeleteTraffic(r.Context(), filter)
	if err != nil {
		writeBackendError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func parseBoolParam(raw string) (bool, error) {
	return parseBoolDefault(raw, false)
}

func parseBoolDefault(raw string, def bool) (bool, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return def, nil
	}
	return strconv.ParseBool(raw)
}

func parseIntDefault(raw string, def int) (int, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return def, nil
	}
	return strconv.Atoi(raw)
}

func parseTimeParam(raw string) (*time.Time, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	if ts, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		u := ts.UTC()
		return &u, nil
	}
	if ts, err := time.Parse("2006-01-02", raw); err == nil {
		u := ts.UTC()
		return &u, nil
	}
	return nil, fmt.Errorf("expected RFC3339 timestamp or YYYY-MM-DD, got %q", raw)
}

func writeBackendError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrNotFound):
		writeError(w, http.StatusNotFound, err)
	case errors.Is(err, ErrBadRequest):
		writeError(w, http.StatusBadRequest, err)
	case errors.Is(err, ErrUnavailable):
		writeError(w, http.StatusServiceUnavailable, err)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		writeError(w, http.StatusServiceUnavailable, err)
	default:
		writeError(w, http.StatusInternalServerError, err)
	}
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, ErrorResponse{Error: err.Error()})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(payload)
}
