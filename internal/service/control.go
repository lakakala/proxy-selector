package service

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"proxy-selector/internal/control"
	"proxy-selector/internal/forward"
)

var _ control.Backend = (*Service)(nil)

func (s *Service) Status(_ context.Context) control.StatusResponse {
	uptime := max(0, time.Since(s.startedAt))
	inputs := make([]control.InputStatus, 0, len(s.inputs))
	for _, entry := range s.inputs {
		inputs = append(inputs, control.InputStatus{
			Group:   entry.group,
			Type:    entry.protocol,
			Address: entry.endpoint.Addr().String(),
		})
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
