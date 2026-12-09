package forward

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/routing"
	"proxy-selector/internal/strategy"
)

// ConnectionInfo is a point-in-time snapshot of an active forwarded TCP or UDP connection.
type ConnectionInfo struct {
	ID            uint64
	Input         string
	InputProtocol string
	HTTPMethod    string
	InputGroup    *int
	Protocol      string
	SourceIP      string
	SourcePort    uint16
	Username      string
	Domain        string
	Destination   string
	DestinationIP string
	ResolvedIP    string
	Rule          string
	OutputKey     string
	Node          string
	DetourChain   []string
	StartedAt     time.Time
	Duration      time.Duration
	UploadBytes   int64
	DownloadBytes int64
}

// ConnectionFilter selects active connections by non-empty fields.
type ConnectionFilter struct {
	Protocol  string
	Input     string
	OutputKey string
	Node      string
	SourceIP  string
	Domain    string
}

func (f ConnectionFilter) matches(info ConnectionInfo) bool {
	if v := strings.TrimSpace(f.Protocol); v != "" && !strings.EqualFold(info.Protocol, v) {
		return false
	}
	if v := strings.TrimSpace(f.Input); v != "" {
		if !strings.EqualFold(info.Input, v) && !strings.EqualFold(info.InputProtocol, v) {
			return false
		}
	}
	if v := strings.TrimSpace(f.OutputKey); v != "" && info.OutputKey != v {
		return false
	}
	if v := strings.TrimSpace(f.Node); v != "" && info.Node != v {
		return false
	}
	if v := strings.TrimSpace(f.SourceIP); v != "" && info.SourceIP != v {
		return false
	}
	if v := strings.TrimSpace(f.Domain); v != "" {
		want := routing.NormalizeDomain(v)
		if !strings.EqualFold(info.Domain, want) {
			return false
		}
	}
	return true
}

type connectionMeta struct {
	input         string
	inputProtocol string
	httpMethod    string
	inputGroup    *int
	protocol      string
	sourceIP      string
	sourcePort    uint16
	username      string
	domain        string
	destination   string
	destinationIP string
	resolvedIP    string
	rule          string
	outputKey     string
	node          string
	detourChain   []string
}

type activeConn struct {
	id       uint64
	meta     connectionMeta
	started  time.Time
	upload   *atomic.Int64
	download *atomic.Int64
	closeFn  func()
}

func (a activeConn) snapshot(now time.Time) ConnectionInfo {
	var groupCopy *int
	if a.meta.inputGroup != nil {
		g := *a.meta.inputGroup
		groupCopy = &g
	}
	return ConnectionInfo{
		ID:            a.id,
		Input:         a.meta.input,
		InputProtocol: a.meta.inputProtocol,
		HTTPMethod:    a.meta.httpMethod,
		InputGroup:    groupCopy,
		Protocol:      a.meta.protocol,
		SourceIP:      a.meta.sourceIP,
		SourcePort:    a.meta.sourcePort,
		Username:      a.meta.username,
		Domain:        a.meta.domain,
		Destination:   a.meta.destination,
		DestinationIP: a.meta.destinationIP,
		ResolvedIP:    a.meta.resolvedIP,
		Rule:          a.meta.rule,
		OutputKey:     a.meta.outputKey,
		Node:          a.meta.node,
		DetourChain:   slices.Clone(a.meta.detourChain),
		StartedAt:     a.started,
		Duration:      max(0, now.Sub(a.started)),
		UploadBytes:   a.upload.Load(),
		DownloadBytes: a.download.Load(),
	}
}

// ConnTracker tracks live proxied connections and supports inspecting or force-closing them.
type ConnTracker struct {
	nextID atomic.Uint64
	mu     sync.RWMutex
	conns  map[uint64]activeConn
}

func NewConnTracker() *ConnTracker {
	return &ConnTracker{conns: make(map[uint64]activeConn)}
}

func (t *ConnTracker) allocateID() uint64 {
	return t.nextID.Add(1)
}

func (t *ConnTracker) insert(entry activeConn) {
	t.mu.Lock()
	if t.conns == nil {
		t.conns = make(map[uint64]activeConn)
	}
	t.conns[entry.id] = entry
	t.mu.Unlock()
}

func (t *ConnTracker) unregister(id uint64) {
	t.mu.Lock()
	delete(t.conns, id)
	t.mu.Unlock()
}

func (t *ConnTracker) Count() int {
	if t == nil {
		return 0
	}
	t.mu.RLock()
	n := len(t.conns)
	t.mu.RUnlock()
	return n
}

func (t *ConnTracker) List(filter ConnectionFilter) []ConnectionInfo {
	if t == nil {
		return nil
	}
	now := time.Now()
	t.mu.RLock()
	result := make([]ConnectionInfo, 0, len(t.conns))
	for _, entry := range t.conns {
		info := entry.snapshot(now)
		if filter.matches(info) {
			result = append(result, info)
		}
	}
	t.mu.RUnlock()
	slices.SortFunc(result, func(a, b ConnectionInfo) int {
		return cmp.Compare(a.ID, b.ID)
	})
	return result
}

func (t *ConnTracker) Close(id uint64) bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	entry, ok := t.conns[id]
	if ok {
		delete(t.conns, id)
	}
	t.mu.Unlock()
	if !ok {
		return false
	}
	if entry.closeFn != nil {
		entry.closeFn()
	}
	return true
}

func (t *ConnTracker) CloseMatching(filter ConnectionFilter) []uint64 {
	if t == nil {
		return nil
	}
	now := time.Now()
	var ids []uint64
	var closers []func()
	t.mu.Lock()
	for id, entry := range t.conns {
		if filter.matches(entry.snapshot(now)) {
			ids = append(ids, id)
			if entry.closeFn != nil {
				closers = append(closers, entry.closeFn)
			}
			delete(t.conns, id)
		}
	}
	t.mu.Unlock()
	for _, fn := range closers {
		fn()
	}
	slices.Sort(ids)
	return ids
}

func (r Router) buildConnectionMeta(protocol strategy.Protocol, dst M.Socksaddr, reqMeta RequestMeta, routeMeta RouteMeta, nodes []string) connectionMeta {
	inputType := reqMeta.InputProtocol
	if r.Input != nil && r.Input.Type != "" {
		inputType = r.Input.Type
	}
	var inputProto string
	if reqMeta.InputProtocol != "" && inputType != "" && reqMeta.InputProtocol != inputType {
		inputProto = reqMeta.InputProtocol
	}
	var group *int
	if r.Input != nil && r.Input.Group >= 0 {
		g := r.Input.Group
		group = &g
	}
	meta := connectionMeta{
		input:         inputType,
		inputProtocol: inputProto,
		httpMethod:    reqMeta.HTTPMethod,
		inputGroup:    group,
		protocol:      protocol.String(),
		username:      reqMeta.Username,
		outputKey:     routeMeta.OutputKey,
	}
	if reqMeta.Source.IsValid() {
		meta.sourceIP = reqMeta.Source.Addr().String()
		meta.sourcePort = reqMeta.Source.Port()
	}
	domain := (routing.Request{Destination: dst}).Domain()
	meta.domain = domain
	if dst.IsValid() {
		meta.destination = dst.String()
	}
	if domain == "" {
		if ip := routing.LiteralIP(dst); ip.IsValid() {
			meta.destinationIP = ip.String()
		}
	} else if routeMeta.ResolvedIP.IsValid() {
		meta.resolvedIP = routeMeta.ResolvedIP.String()
	}
	if routeMeta.RuleIndex >= 0 {
		if routeMeta.RuleType != "" {
			meta.rule = fmt.Sprintf("routers[%d]:%s", routeMeta.RuleIndex, routeMeta.RuleType)
		} else {
			meta.rule = fmt.Sprintf("routers[%d]", routeMeta.RuleIndex)
		}
	}
	if len(nodes) > 0 {
		meta.node = nodes[len(nodes)-1]
		if len(nodes) > 1 {
			meta.detourChain = slices.Clone(nodes)
		}
	}
	return meta
}
