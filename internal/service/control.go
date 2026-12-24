package service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"proxy-selector/internal/control"
	"proxy-selector/internal/forward"
	"proxy-selector/internal/input"
	"proxy-selector/internal/traffic"
)

var _ control.Backend = (*Service)(nil)

func (s *Service) Status(_ context.Context) control.StatusResponse {
	uptime := max(0, time.Since(s.startedAt))
	inputs := make([]control.InputStatus, 0, len(s.inputs))
	for _, entry := range s.inputs {
		item := control.InputStatus{
			Group:   entry.group,
			Type:    entry.protocol,
			Address: entry.endpoint.Addr().String(),
		}
		if reporter, ok := entry.endpoint.(input.StatusReporter); ok {
			st := reporter.Status()
			item.State = st.State
			item.Error = st.Error
		}
		inputs = append(inputs, item)
	}
	var probeSrv *control.ProbeServerStatus
	if s.probeServer != nil {
		cfg := s.probeServer.Config()
		probeSrv = &control.ProbeServerStatus{
			Address:             s.probeServer.Addr().String(),
			MaxConns:            cfg.MaxConns,
			MaxDownloadBytes:    cfg.MaxDownloadBytes.String(),
			MaxDownloadDuration: cfg.MaxDownloadDuration.String(),
			MaxUploadBytes:      cfg.MaxUploadBytes.String(),
			MaxUploadDuration:   cfg.MaxUploadDuration.String(),
			MaxPingCount:        cfg.MaxPingCount,
			IdleTimeout:         cfg.IdleTimeout.String(),
		}
	}
	var geoStatuses []control.GeodataStatus
	if s.geodata != nil {
		for _, ds := range s.geodata.Status() {
			item := control.GeodataStatus{
				Name:      ds.Name,
				Path:      ds.Path,
				LastError: ds.LastError,
			}
			if !ds.UpdatedAt.IsZero() {
				ts := ds.UpdatedAt
				item.UpdatedAt = &ts
			}
			geoStatuses = append(geoStatuses, item)
		}
	}
	var trafficStatus *control.TrafficStatsStatus
	if s.traffic != nil {
		tcfg := s.traffic.Config()
		trafficStatus = &control.TrafficStatsStatus{
			Enabled:       true,
			Database:      tcfg.Database,
			RetentionDays: tcfg.RetentionDays,
			FlushInterval: tcfg.FlushInterval.String(),
		}
	}
	return control.StatusResponse{
		Version:           s.version,
		PID:               os.Getpid(),
		StartedAt:         s.startedAt,
		Uptime:            uptime.Truncate(time.Millisecond).String(),
		UptimeNS:          int64(uptime),
		ConfigPath:        s.configPath,
		LogLevel:          strings.ToLower(s.logLevel.String()),
		LogFormat:         s.logFormat,
		ControlSocket:     s.ControlSocket(),
		ActiveConnections: s.tracker.Count(),
		TrafficStats:      trafficStatus,
		Inputs:            inputs,
		ProbeServer:       probeSrv,
		Outputs:           s.outputs.outputsStatus(),
		Geodata:           geoStatuses,
	}
}

func (s *Service) Outputs(_ context.Context) []control.OutputStatus {
	return s.outputs.outputsStatus()
}

func (s *Service) Nodes(_ context.Context, outputKey string, includeHistory bool) ([]control.NodeStatus, error) {
	return s.outputs.nodesStatus(outputKey, includeHistory)
}

func (s *Service) Probe(ctx context.Context, outputKey string, wait bool) ([]control.OutputProbeTriggerResult, error) {
	return s.outputs.triggerProbe(ctx, outputKey, wait)
}

func (s *Service) RefreshSubscriptions(ctx context.Context, outputKey string) ([]control.SubscriptionRefreshResult, error) {
	return s.outputs.refreshSubscriptions(ctx, outputKey)
}

func (s *Service) RefreshGeodata(ctx context.Context, dataset string) ([]control.GeodataRefreshResult, error) {
	if s.geodata == nil || !s.geodata.HasDatasets() {
		if dataset != "" {
			return nil, fmt.Errorf("%w: geodata dataset %q is not configured", control.ErrNotFound, dataset)
		}
		return nil, nil
	}
	raw, err := s.geodata.RefreshNow(ctx, dataset)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", control.ErrNotFound, err)
	}
	results := make([]control.GeodataRefreshResult, 0, len(raw))
	for _, r := range raw {
		item := control.GeodataRefreshResult{
			Name: r.Name,
			Path: r.Path,
		}
		if !r.UpdatedAt.IsZero() {
			ts := r.UpdatedAt
			item.UpdatedAt = &ts
		}
		if r.Err != nil {
			item.Error = r.Err.Error()
		}
		results = append(results, item)
	}
	return results, nil
}

func (s *Service) Connections(_ context.Context, filter control.ConnectionFilter) []control.ConnectionInfo {
	raw := s.tracker.List(toForwardFilter(filter))
	out := make([]control.ConnectionInfo, 0, len(raw))
	for _, c := range raw {
		out = append(out, control.ConnectionInfo{
			ID:            c.ID,
			Input:         c.Input,
			InputProtocol: c.InputProtocol,
			HTTPMethod:    c.HTTPMethod,
			InputGroup:    c.InputGroup,
			Protocol:      c.Protocol,
			SourceIP:      c.SourceIP,
			SourcePort:    c.SourcePort,
			Username:      c.Username,
			Domain:        c.Domain,
			Destination:   c.Destination,
			DestinationIP: c.DestinationIP,
			ResolvedIP:    c.ResolvedIP,
			Rule:          c.Rule,
			OutputKey:     c.OutputKey,
			Node:          c.Node,
			DetourChain:   c.DetourChain,
			StartedAt:     c.StartedAt,
			DurationNS:    int64(c.Duration),
			Duration:      c.Duration.Truncate(time.Millisecond).String(),
			UploadBytes:   c.UploadBytes,
			DownloadBytes: c.DownloadBytes,
		})
	}
	return out
}

func (s *Service) CloseConnection(_ context.Context, id uint64) bool {
	return s.tracker.Close(id)
}

func (s *Service) CloseConnections(_ context.Context, filter control.ConnectionFilter) []uint64 {
	return s.tracker.CloseMatching(toForwardFilter(filter))
}

func (s *Service) TrafficDomains(ctx context.Context, query control.TrafficDomainsQuery) (control.TrafficDomainsResponse, error) {
	if s.traffic == nil {
		return control.TrafficDomainsResponse{}, fmt.Errorf("%w: traffic_stats is disabled (set traffic_stats.enabled: true in config)", control.ErrUnavailable)
	}
	res, err := s.traffic.QueryDomains(ctx, traffic.DomainsQuery{
		Since:      query.Since,
		Until:      query.Until,
		Domain:     query.Domain,
		Suffix:     query.Suffix,
		OutputKey:  query.OutputKey,
		TargetType: query.TargetType,
		ByOutput:   query.ByOutput,
		Sort:       query.Sort,
		Limit:      query.Limit,
		Offset:     query.Offset,
	})
	if err != nil {
		return control.TrafficDomainsResponse{}, mapTrafficError(err)
	}
	entries := make([]control.DomainTrafficEntry, 0, len(res.Entries))
	for _, e := range res.Entries {
		entries = append(entries, control.DomainTrafficEntry{
			Domain:        e.Domain,
			OutputKey:     e.OutputKey,
			IsIP:          e.IsIP,
			UploadBytes:   e.UploadBytes,
			DownloadBytes: e.DownloadBytes,
			TotalBytes:    e.TotalBytes,
			Connections:   e.Connections,
			LastSeen:      e.LastSeen,
		})
	}
	return control.TrafficDomainsResponse{
		Since:    query.Since,
		Until:    query.Until,
		ByOutput: res.ByOutput,
		Summary:  toControlTrafficSummary(res.Summary),
		Entries:  entries,
	}, nil
}

func (s *Service) TrafficBuckets(ctx context.Context, query control.TrafficBucketsQuery) (control.TrafficBucketsResponse, error) {
	if s.traffic == nil {
		return control.TrafficBucketsResponse{}, fmt.Errorf("%w: traffic_stats is disabled (set traffic_stats.enabled: true in config)", control.ErrUnavailable)
	}
	res, err := s.traffic.QueryBuckets(ctx, traffic.BucketsQuery{
		Since:          query.Since,
		Until:          query.Until,
		Domain:         query.Domain,
		Suffix:         query.Suffix,
		OutputKey:      query.OutputKey,
		TargetType:     query.TargetType,
		Granularity:    query.Granularity,
		TZOffsetSecond: query.TZOffsetSecond,
	})
	if err != nil {
		return control.TrafficBucketsResponse{}, mapTrafficError(err)
	}
	buckets := make([]control.TrafficBucketEntry, 0, len(res.Buckets))
	for _, b := range res.Buckets {
		buckets = append(buckets, control.TrafficBucketEntry{
			BucketStart:   b.BucketStart,
			UploadBytes:   b.UploadBytes,
			DownloadBytes: b.DownloadBytes,
			TotalBytes:    b.TotalBytes,
			Connections:   b.Connections,
		})
	}
	return control.TrafficBucketsResponse{
		Since:       query.Since,
		Until:       query.Until,
		Granularity: res.Granularity,
		Summary:     toControlTrafficSummary(res.Summary),
		Buckets:     buckets,
	}, nil
}

func (s *Service) DeleteTraffic(ctx context.Context, filter control.TrafficDeleteFilter) (control.TrafficDeleteResponse, error) {
	if s.traffic == nil {
		return control.TrafficDeleteResponse{}, fmt.Errorf("%w: traffic_stats is disabled (set traffic_stats.enabled: true in config)", control.ErrUnavailable)
	}
	deleted, err := s.traffic.Delete(ctx, traffic.DeleteFilter{
		Before:    filter.Before,
		Domain:    filter.Domain,
		OutputKey: filter.OutputKey,
		All:       filter.All,
	})
	if err != nil {
		return control.TrafficDeleteResponse{}, mapTrafficError(err)
	}
	return control.TrafficDeleteResponse{DeletedRows: deleted}, nil
}

func toControlTrafficSummary(s traffic.Summary) control.TrafficSummary {
	return control.TrafficSummary{
		UploadBytes:   s.UploadBytes,
		DownloadBytes: s.DownloadBytes,
		TotalBytes:    s.TotalBytes,
		Connections:   s.Connections,
		TotalEntries:  s.TotalEntries,
	}
}

func mapTrafficError(err error) error {
	if errors.Is(err, traffic.ErrInvalidQuery) {
		return fmt.Errorf("%w: %v", control.ErrBadRequest, err)
	}
	return err
}

func toForwardFilter(filter control.ConnectionFilter) forward.ConnectionFilter {
	return forward.ConnectionFilter{
		Protocol:  filter.Protocol,
		Input:     filter.Input,
		OutputKey: filter.OutputKey,
		Node:      filter.Node,
		SourceIP:  filter.SourceIP,
		Domain:    filter.Domain,
	}
}
