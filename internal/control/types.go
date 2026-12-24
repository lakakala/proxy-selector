// Package control implements the local Unix Domain Socket HTTP+JSON control plane
// shared between the proxy-selector daemon and proxy-selector-ctl CLI.
package control

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

var (
	ErrNotFound    = errors.New("not found")
	ErrBadRequest  = errors.New("bad request")
	ErrUnavailable = errors.New("unavailable")
)

type ErrorResponse struct {
	Error string `json:"error"`
}

// APIError represents a non-2xx JSON response from the control server.
type APIError struct {
	StatusCode int
	Message    string
}

func (e *APIError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return fmt.Sprintf("control server returned HTTP %d", e.StatusCode)
}

type StatusResponse struct {
	Version           string              `json:"version"`
	PID               int                 `json:"pid"`
	StartedAt         time.Time           `json:"started_at"`
	Uptime            string              `json:"uptime"`
	UptimeNS          int64               `json:"uptime_ns"`
	ConfigPath        string              `json:"config_path,omitempty"`
	LogLevel          string              `json:"log_level"`
	LogFormat         string              `json:"log_format"`
	ControlSocket     string              `json:"control_socket"`
	ActiveConnections int                 `json:"active_connections"`
	TrafficStats      *TrafficStatsStatus `json:"traffic_stats,omitempty"`
	Inputs            []InputStatus       `json:"inputs"`
	ProbeServer       *ProbeServerStatus  `json:"probe_server,omitempty"`
	Outputs           []OutputStatus      `json:"outputs"`
	Geodata           []GeodataStatus     `json:"geodata,omitempty"`
}

type TrafficStatsStatus struct {
	Enabled       bool   `json:"enabled"`
	Database      string `json:"database,omitempty"`
	RetentionDays int    `json:"retention_days"`
	FlushInterval string `json:"flush_interval,omitempty"`
}

type InputStatus struct {
	Group   int    `json:"group"`
	Type    string `json:"type"`
	Address string `json:"address"`
	State   string `json:"state,omitempty"`
	Error   string `json:"error,omitempty"`
}

type ProbeServerStatus struct {
	Address             string `json:"address"`
	MaxConns            int    `json:"max_conns"`
	MaxDownloadBytes    string `json:"max_download_bytes"`
	MaxDownloadDuration string `json:"max_download_duration"`
	MaxUploadBytes      string `json:"max_upload_bytes"`
	MaxUploadDuration   string `json:"max_upload_duration"`
	MaxPingCount        int    `json:"max_ping_count"`
	IdleTimeout         string `json:"idle_timeout"`
}

type GeodataStatus struct {
	Name      string     `json:"name"`
	Path      string     `json:"path"`
	UpdatedAt *time.Time `json:"updated_at,omitempty"`
	LastError string     `json:"last_error,omitempty"`
}

type OutputStatus struct {
	Key                     string     `json:"key"`
	Type                    string     `json:"type"`
	Strategy                string     `json:"strategy,omitempty"`
	Detour                  string     `json:"detour,omitempty"`
	References              []string   `json:"references,omitempty"`
	ProbeType               string     `json:"probe_type,omitempty"`
	UDPEnabled              bool       `json:"udp_enabled,omitempty"`
	Probing                 bool       `json:"probing,omitempty"`
	Queued                  bool       `json:"queued,omitempty"`
	Rounds                  uint64     `json:"rounds,omitempty"`
	LastRoundEnd            *time.Time `json:"last_round_end,omitempty"`
	NodeCount               int        `json:"node_count"`
	TCPHealthy              int        `json:"tcp_healthy"`
	UDPHealthy              int        `json:"udp_healthy"`
	BestTCPNode             string     `json:"best_tcp_node,omitempty"`
	BestTCPLatencyMS        float64    `json:"best_tcp_latency_ms,omitempty"`
	BestDownloadNode        string     `json:"best_download_node,omitempty"`
	BestDownloadBytesPerSec uint64     `json:"best_download_bytes_per_sec,omitempty"`
	SubscriptionUpdatedAt   *time.Time `json:"subscription_updated_at,omitempty"`
	SubscriptionError       string     `json:"subscription_error,omitempty"`
}

type OutputsResponse struct {
	Outputs []OutputStatus `json:"outputs"`
}

type DelaySampleStatus struct {
	Time                time.Time `json:"time"`
	OK                  bool      `json:"ok"`
	LatencyMS           float64   `json:"latency_ms,omitempty"`
	JitterMS            float64   `json:"jitter_ms,omitempty"`
	DownloadBytesPerSec uint64    `json:"download_bytes_per_sec,omitempty"`
	UploadBytesPerSec   uint64    `json:"upload_bytes_per_sec,omitempty"`
}

type ProtocolHealthStatus struct {
	Tested              bool                `json:"tested"`
	Healthy             bool                `json:"healthy"`
	Eligible            bool                `json:"eligible"`
	LatencyMS           float64             `json:"latency_ms,omitempty"`
	ConnectLatencyMS    float64             `json:"connect_latency_ms,omitempty"`
	HandshakeLatencyMS  float64             `json:"handshake_latency_ms,omitempty"`
	RTTMinMS            float64             `json:"rtt_min_ms,omitempty"`
	RTTAvgMS            float64             `json:"rtt_avg_ms,omitempty"`
	RTTMedianMS         float64             `json:"rtt_median_ms,omitempty"`
	RTTP95MS            float64             `json:"rtt_p95_ms,omitempty"`
	RTTMaxMS            float64             `json:"rtt_max_ms,omitempty"`
	JitterMS            float64             `json:"jitter_ms,omitempty"`
	DownloadBytesPerSec uint64              `json:"download_bytes_per_sec,omitempty"`
	UploadBytesPerSec   uint64              `json:"upload_bytes_per_sec,omitempty"`
	BandwidthMeasuredAt *time.Time          `json:"bandwidth_measured_at,omitempty"`
	FailedTimes         int                 `json:"failed_times"`
	RecoveredAt         *time.Time          `json:"recovered_at,omitempty"`
	History             []DelaySampleStatus `json:"history,omitempty"`
}

type NodeStatus struct {
	OutputKey string                `json:"output_key"`
	Name      string                `json:"name"`
	Type      string                `json:"type"`
	Endpoint  string                `json:"endpoint,omitempty"`
	Detour    string                `json:"detour,omitempty"`
	TCP       *ProtocolHealthStatus `json:"tcp,omitempty"`
	UDP       *ProtocolHealthStatus `json:"udp,omitempty"`
}

type NodesResponse struct {
	OutputKey string       `json:"output_key,omitempty"`
	Nodes     []NodeStatus `json:"nodes"`
}

type OutputProbeTriggerResult struct {
	OutputKey               string  `json:"output_key"`
	Status                  string  `json:"status"`
	Rounds                  uint64  `json:"rounds,omitempty"`
	NodeCount               int     `json:"node_count"`
	TCPHealthy              int     `json:"tcp_healthy"`
	UDPHealthy              int     `json:"udp_healthy"`
	BestTCPNode             string  `json:"best_tcp_node,omitempty"`
	BestTCPLatencyMS        float64 `json:"best_tcp_latency_ms,omitempty"`
	BestDownloadNode        string  `json:"best_download_node,omitempty"`
	BestDownloadBytesPerSec uint64  `json:"best_download_bytes_per_sec,omitempty"`
	Error                   string  `json:"error,omitempty"`
}

type ProbeResponse struct {
	Results []OutputProbeTriggerResult `json:"results"`
}

type SubscriptionRefreshResult struct {
	OutputKey string     `json:"output_key"`
	Nodes     int        `json:"nodes"`
	Skipped   int        `json:"skipped"`
	UpdatedAt *time.Time `json:"updated_at,omitempty"`
	Error     string     `json:"error,omitempty"`
}

type SubscriptionRefreshResponse struct {
	Results []SubscriptionRefreshResult `json:"results"`
}

type GeodataRefreshResult struct {
	Name      string     `json:"name"`
	Path      string     `json:"path"`
	UpdatedAt *time.Time `json:"updated_at,omitempty"`
	Error     string     `json:"error,omitempty"`
}

type GeodataRefreshResponse struct {
	Results []GeodataRefreshResult `json:"results"`
}

type ConnectionInfo struct {
	ID            uint64    `json:"id"`
	Input         string    `json:"input"`
	InputProtocol string    `json:"input_protocol,omitempty"`
	HTTPMethod    string    `json:"http_method,omitempty"`
	InputGroup    *int      `json:"input_group,omitempty"`
	Protocol      string    `json:"protocol"`
	SourceIP      string    `json:"source_ip,omitempty"`
	SourcePort    uint16    `json:"source_port,omitempty"`
	Username      string    `json:"username,omitempty"`
	Domain        string    `json:"domain,omitempty"`
	Destination   string    `json:"destination"`
	DestinationIP string    `json:"destination_ip,omitempty"`
	ResolvedIP    string    `json:"resolved_ip,omitempty"`
	Rule          string    `json:"rule,omitempty"`
	OutputKey     string    `json:"output_key,omitempty"`
	Node          string    `json:"node,omitempty"`
	DetourChain   []string  `json:"detour_chain,omitempty"`
	StartedAt     time.Time `json:"started_at"`
	DurationNS    int64     `json:"duration_ns"`
	Duration      string    `json:"duration"`
	UploadBytes   int64     `json:"upload_bytes"`
	DownloadBytes int64     `json:"download_bytes"`
}

type ConnectionFilter struct {
	Protocol  string
	Input     string
	OutputKey string
	Node      string
	SourceIP  string
	Domain    string
}

func (f ConnectionFilter) IsEmpty() bool {
	return strings.TrimSpace(f.Protocol) == "" &&
		strings.TrimSpace(f.Input) == "" &&
		strings.TrimSpace(f.OutputKey) == "" &&
		strings.TrimSpace(f.Node) == "" &&
		strings.TrimSpace(f.SourceIP) == "" &&
		strings.TrimSpace(f.Domain) == ""
}

type ConnectionsResponse struct {
	Total       int              `json:"total"`
	Connections []ConnectionInfo `json:"connections"`
}

type CloseConnectionsResponse struct {
	Closed int      `json:"closed"`
	IDs    []uint64 `json:"ids"`
}

type TrafficDomainsQuery struct {
	Since      *time.Time
	Until      *time.Time
	Domain     string
	Suffix     string
	OutputKey  string
	TargetType string
	ByOutput   bool
	Sort       string
	Limit      int
	Offset     int
}

type DomainTrafficEntry struct {
	Domain        string    `json:"domain"`
	OutputKey     string    `json:"output_key,omitempty"`
	IsIP          bool      `json:"is_ip"`
	UploadBytes   int64     `json:"upload_bytes"`
	DownloadBytes int64     `json:"download_bytes"`
	TotalBytes    int64     `json:"total_bytes"`
	Connections   int64     `json:"connections"`
	LastSeen      time.Time `json:"last_seen"`
}

type TrafficSummary struct {
	UploadBytes   int64 `json:"upload_bytes"`
	DownloadBytes int64 `json:"download_bytes"`
	TotalBytes    int64 `json:"total_bytes"`
	Connections   int64 `json:"connections"`
	TotalEntries  int   `json:"total_entries"`
}

type TrafficDomainsResponse struct {
	Since    *time.Time           `json:"since,omitempty"`
	Until    *time.Time           `json:"until,omitempty"`
	ByOutput bool                 `json:"by_output"`
	Summary  TrafficSummary       `json:"summary"`
	Entries  []DomainTrafficEntry `json:"entries"`
}

type TrafficBucketsQuery struct {
	Since          *time.Time
	Until          *time.Time
	Domain         string
	Suffix         string
	OutputKey      string
	TargetType     string
	Granularity    string
	TZOffsetSecond int
}

type TrafficBucketEntry struct {
	BucketStart   time.Time `json:"bucket_start"`
	UploadBytes   int64     `json:"upload_bytes"`
	DownloadBytes int64     `json:"download_bytes"`
	TotalBytes    int64     `json:"total_bytes"`
	Connections   int64     `json:"connections"`
}

type TrafficBucketsResponse struct {
	Since       *time.Time           `json:"since,omitempty"`
	Until       *time.Time           `json:"until,omitempty"`
	Granularity string               `json:"granularity"`
	Summary     TrafficSummary       `json:"summary"`
	Buckets     []TrafficBucketEntry `json:"buckets"`
}

type TrafficDeleteFilter struct {
	Before    *time.Time
	Domain    string
	OutputKey string
	All       bool
}

func (f TrafficDeleteFilter) HasFilter() bool {
	return f.Before != nil ||
		strings.TrimSpace(f.Domain) != "" ||
		strings.TrimSpace(f.OutputKey) != ""
}

type TrafficDeleteResponse struct {
	DeletedRows int64 `json:"deleted_rows"`
}

// Backend is implemented by internal/service to serve control plane operations.
type Backend interface {
	Status(ctx context.Context) StatusResponse
	Outputs(ctx context.Context) []OutputStatus
	Nodes(ctx context.Context, outputKey string, includeHistory bool) ([]NodeStatus, error)
	Probe(ctx context.Context, outputKey string, wait bool) ([]OutputProbeTriggerResult, error)
	RefreshSubscriptions(ctx context.Context, outputKey string) ([]SubscriptionRefreshResult, error)
	RefreshGeodata(ctx context.Context, dataset string) ([]GeodataRefreshResult, error)
	Connections(ctx context.Context, filter ConnectionFilter) []ConnectionInfo
	CloseConnection(ctx context.Context, id uint64) bool
	CloseConnections(ctx context.Context, filter ConnectionFilter) []uint64
	TrafficDomains(ctx context.Context, query TrafficDomainsQuery) (TrafficDomainsResponse, error)
	TrafficBuckets(ctx context.Context, query TrafficBucketsQuery) (TrafficBucketsResponse, error)
	DeleteTraffic(ctx context.Context, filter TrafficDeleteFilter) (TrafficDeleteResponse, error)
}
