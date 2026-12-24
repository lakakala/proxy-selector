package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const maxResponseBody = 16 << 20

type Client struct {
	socketPath string
	httpClient *http.Client
}

// NewClient constructs an HTTP+JSON control client communicating over socketPath.
func NewClient(socketPath string, timeout time.Duration) *Client {
	transport := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", socketPath)
		},
	}
	return &Client{
		socketPath: socketPath,
		httpClient: &http.Client{
			Transport: transport,
			Timeout:   timeout,
		},
	}
}

func (c *Client) SocketPath() string {
	return c.socketPath
}

func (c *Client) Status(ctx context.Context) (StatusResponse, error) {
	var resp StatusResponse
	err := c.doJSON(ctx, http.MethodGet, "/api/v1/status", nil, &resp)
	return resp, err
}

func (c *Client) Outputs(ctx context.Context) (OutputsResponse, error) {
	var resp OutputsResponse
	err := c.doJSON(ctx, http.MethodGet, "/api/v1/outputs", nil, &resp)
	return resp, err
}

func (c *Client) Nodes(ctx context.Context, outputKey string, includeHistory bool) (NodesResponse, error) {
	q := url.Values{}
	if includeHistory {
		q.Set("history", "true")
	}
	endpoint := "/api/v1/nodes"
	if outputKey != "" {
		endpoint = "/api/v1/outputs/" + url.PathEscape(outputKey) + "/nodes"
	}
	var resp NodesResponse
	err := c.doJSON(ctx, http.MethodGet, endpoint, q, &resp)
	return resp, err
}

func (c *Client) Probe(ctx context.Context, outputKey string, wait bool) (ProbeResponse, error) {
	q := url.Values{}
	if outputKey != "" {
		q.Set("output", outputKey)
	}
	if wait {
		q.Set("wait", "true")
	}
	var resp ProbeResponse
	err := c.doJSON(ctx, http.MethodPost, "/api/v1/probe", q, &resp)
	return resp, err
}

func (c *Client) RefreshSubscriptions(ctx context.Context, outputKey string) (SubscriptionRefreshResponse, error) {
	q := url.Values{}
	if outputKey != "" {
		q.Set("output", outputKey)
	}
	var resp SubscriptionRefreshResponse
	err := c.doJSON(ctx, http.MethodPost, "/api/v1/refresh/subscriptions", q, &resp)
	return resp, err
}

func (c *Client) RefreshGeodata(ctx context.Context, dataset string) (GeodataRefreshResponse, error) {
	q := url.Values{}
	if dataset != "" {
		q.Set("dataset", dataset)
	}
	var resp GeodataRefreshResponse
	err := c.doJSON(ctx, http.MethodPost, "/api/v1/refresh/geodata", q, &resp)
	return resp, err
}

func (c *Client) Connections(ctx context.Context, filter ConnectionFilter) (ConnectionsResponse, error) {
	var resp ConnectionsResponse
	err := c.doJSON(ctx, http.MethodGet, "/api/v1/connections", filterQuery(filter), &resp)
	return resp, err
}

func (c *Client) CloseConnection(ctx context.Context, id uint64) (CloseConnectionsResponse, error) {
	var resp CloseConnectionsResponse
	err := c.doJSON(ctx, http.MethodDelete, "/api/v1/connections/"+strconv.FormatUint(id, 10), nil, &resp)
	return resp, err
}

func (c *Client) CloseConnections(ctx context.Context, all bool, filter ConnectionFilter) (CloseConnectionsResponse, error) {
	q := filterQuery(filter)
	if all {
		q.Set("all", "true")
	}
	var resp CloseConnectionsResponse
	err := c.doJSON(ctx, http.MethodDelete, "/api/v1/connections", q, &resp)
	return resp, err
}

func (c *Client) TrafficDomains(ctx context.Context, query TrafficDomainsQuery) (TrafficDomainsResponse, error) {
	q := url.Values{}
	if query.Since != nil {
		q.Set("since", query.Since.UTC().Format(time.RFC3339))
	}
	if query.Until != nil {
		q.Set("until", query.Until.UTC().Format(time.RFC3339))
	}
	if s := strings.TrimSpace(query.Domain); s != "" {
		q.Set("domain", s)
	}
	if s := strings.TrimSpace(query.Suffix); s != "" {
		q.Set("suffix", s)
	}
	if s := strings.TrimSpace(query.OutputKey); s != "" {
		q.Set("output", s)
	}
	if s := strings.TrimSpace(query.TargetType); s != "" {
		q.Set("target_type", s)
	}
	q.Set("by_output", strconv.FormatBool(query.ByOutput))
	if s := strings.TrimSpace(query.Sort); s != "" {
		q.Set("sort", s)
	}
	if query.Limit >= 0 {
		q.Set("limit", strconv.Itoa(query.Limit))
	}
	if query.Offset > 0 {
		q.Set("offset", strconv.Itoa(query.Offset))
	}
	var resp TrafficDomainsResponse
	err := c.doJSON(ctx, http.MethodGet, "/api/v1/traffic/domains", q, &resp)
	return resp, err
}

func (c *Client) TrafficBuckets(ctx context.Context, query TrafficBucketsQuery) (TrafficBucketsResponse, error) {
	q := url.Values{}
	if query.Since != nil {
		q.Set("since", query.Since.UTC().Format(time.RFC3339))
	}
	if query.Until != nil {
		q.Set("until", query.Until.UTC().Format(time.RFC3339))
	}
	if s := strings.TrimSpace(query.Domain); s != "" {
		q.Set("domain", s)
	}
	if s := strings.TrimSpace(query.Suffix); s != "" {
		q.Set("suffix", s)
	}
	if s := strings.TrimSpace(query.OutputKey); s != "" {
		q.Set("output", s)
	}
	if s := strings.TrimSpace(query.TargetType); s != "" {
		q.Set("target_type", s)
	}
	if s := strings.TrimSpace(query.Granularity); s != "" {
		q.Set("granularity", s)
	}
	if query.TZOffsetSecond != 0 {
		q.Set("tz_offset", strconv.Itoa(query.TZOffsetSecond))
	}
	var resp TrafficBucketsResponse
	err := c.doJSON(ctx, http.MethodGet, "/api/v1/traffic/buckets", q, &resp)
	return resp, err
}

func (c *Client) DeleteTraffic(ctx context.Context, filter TrafficDeleteFilter) (TrafficDeleteResponse, error) {
	q := url.Values{}
	if filter.All {
		q.Set("all", "true")
	}
	if filter.Before != nil {
		q.Set("before", filter.Before.UTC().Format(time.RFC3339))
	}
	if s := strings.TrimSpace(filter.Domain); s != "" {
		q.Set("domain", s)
	}
	if s := strings.TrimSpace(filter.OutputKey); s != "" {
		q.Set("output", s)
	}
	var resp TrafficDeleteResponse
	err := c.doJSON(ctx, http.MethodDelete, "/api/v1/traffic", q, &resp)
	return resp, err
}

func filterQuery(filter ConnectionFilter) url.Values {
	q := url.Values{}
	if s := strings.TrimSpace(filter.Protocol); s != "" {
		q.Set("protocol", s)
	}
	if s := strings.TrimSpace(filter.Input); s != "" {
		q.Set("input", s)
	}
	if s := strings.TrimSpace(filter.OutputKey); s != "" {
		q.Set("output", s)
	}
	if s := strings.TrimSpace(filter.Node); s != "" {
		q.Set("node", s)
	}
	if s := strings.TrimSpace(filter.SourceIP); s != "" {
		q.Set("source_ip", s)
	}
	if s := strings.TrimSpace(filter.Domain); s != "" {
		q.Set("domain", s)
	}
	return q
}

func (c *Client) doJSON(ctx context.Context, method, path string, query url.Values, out any) error {
	target := "http://unix" + path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, method, target, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return c.formatTransportError(err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBody))
	if err != nil {
		return fmt.Errorf("read control response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var errResp ErrorResponse
		_ = json.Unmarshal(body, &errResp)
		msg := strings.TrimSpace(errResp.Error)
		if msg == "" {
			msg = strings.TrimSpace(string(body))
		}
		return &APIError{StatusCode: resp.StatusCode, Message: msg}
	}
	if out == nil || len(body) == 0 {
		return nil
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("decode control response: %w", err)
	}
	return nil
}

func (c *Client) formatTransportError(err error) error {
	switch {
	case errors.Is(err, os.ErrNotExist), errors.Is(err, syscall.ENOENT):
		return fmt.Errorf("control socket %q does not exist (is proxy-selector running?): %w", c.socketPath, err)
	case errors.Is(err, os.ErrPermission), errors.Is(err, syscall.EACCES):
		return fmt.Errorf("permission denied accessing control socket %q (check user/group permissions or run with sudo): %w", c.socketPath, err)
	case errors.Is(err, syscall.ECONNREFUSED):
		return fmt.Errorf("connection refused on control socket %q (proxy-selector may have stopped): %w", c.socketPath, err)
	default:
		return fmt.Errorf("connect control socket %q: %w", c.socketPath, err)
	}
}
