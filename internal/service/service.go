package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/config"
	"proxy-selector/internal/control"
	"proxy-selector/internal/forward"
	"proxy-selector/internal/geodata"
	"proxy-selector/internal/input"
	"proxy-selector/internal/routing"
	"proxy-selector/internal/speedtest"
	"proxy-selector/internal/strategy"
	"proxy-selector/internal/traffic"
)

type Options struct {
	Version           string
	ConfigPath        string
	EffectiveLogLevel *slog.Level
}

type boundInput struct {
	group    int
	protocol string
	endpoint input.Endpoint
}

type Service struct {
	outputs     *outputGraph
	inputs      []boundInput
	geodata     *geodata.Store
	probeServer *speedtest.Server
	tracker     *forward.ConnTracker
	traffic     *traffic.Recorder
	control     *control.Server

	version    string
	configPath string
	logLevel   slog.Level
	logFormat  string
	startedAt  time.Time
}

// Listen binds all configured inputs and optional built-in probe_server before any of them starts serving.
func Listen(ctx context.Context, cfg config.Config) (*Service, error) {
	return ListenWithOptions(ctx, cfg, Options{})
}

// ListenWithOptions binds all configured inputs, optional probe_server, and optional local control server.
func ListenWithOptions(ctx context.Context, cfg config.Config, opts Options) (*Service, error) {
	if len(cfg.InputGroups) == 0 && cfg.ProbeServer == nil {
		return nil, errors.New("no proxy inputs or probe_server configured")
	}
	logLevel := cfg.Log.Level
	if opts.EffectiveLogLevel != nil {
		logLevel = *opts.EffectiveLogLevel
	}
	logFormat := cfg.Log.Format
	if logFormat == "" {
		logFormat = config.LogFormatText
	}
	version := opts.Version
	if version == "" {
		version = "dev"
	}
	service := &Service{
		tracker:    forward.NewConnTracker(),
		version:    version,
		configPath: opts.ConfigPath,
		logLevel:   logLevel,
		logFormat:  logFormat,
		startedAt:  time.Now(),
	}
	if cfg.TrafficStats.Enabled {
		rec, err := traffic.Open(traffic.Config{
			Enabled:       cfg.TrafficStats.Enabled,
			Database:      cfg.TrafficStats.Database,
			RetentionDays: cfg.TrafficStats.RetentionDays,
			FlushInterval: cfg.TrafficStats.FlushInterval,
		})
		if err != nil {
			service.Close()
			return nil, fmt.Errorf("traffic_stats: %w", err)
		}
		service.traffic = rec
	}
	if len(cfg.InputGroups) > 0 {
		if strings.TrimSpace(cfg.DataDir) == "" {
			service.Close()
			return nil, errors.New("data must specify a non-empty directory path")
		}
		store, err := geodata.NewStore(cfg.DataDir, cfg.Geodata, cfg.GeoRequirements)
		if err != nil {
			service.Close()
			return nil, err
		}
		service.geodata = store
		var outputs []int
		for i, group := range cfg.InputGroups {
			if len(group.Inputs) == 0 || len(group.Routers) == 0 {
				service.Close()
				return nil, fmt.Errorf("input_groups[%d] requires inputs and routers", i)
			}
			outputs = append(outputs, group.Routers.OutputIndices()...)
			selectWithMeta := func(request routing.Request) (strategy.Selection, forward.RouteMeta, error) {
				request.Geodata = store.Snapshot()
				match, ok := group.Routers.ResolveMatch(request)
				if !ok {
					return strategy.Selection{}, forward.RouteMeta{RuleIndex: -1}, errors.New("no matching route")
				}
				output := cfg.Outputs[match.OutputIndex]
				meta := forward.RouteMeta{
					RuleIndex:  match.RuleIndex,
					RuleType:   match.RuleType,
					OutputKey:  outputLogKey(cfg.Outputs, match.OutputIndex),
					OutputType: output.Type,
					ResolvedIP: match.ResolvedIP,
				}
				if output.Type == config.OutputBlackhole {
					return strategy.Selection{}, meta, forward.ErrBlackhole
				}
				return service.outputs.selectOutput(match.OutputIndex, strategy.Request{
					Protocol: request.Protocol,
					Host:     request.Destination.AddrString(),
				}), meta, nil
			}
			for _, entry := range group.Inputs {
				router := forward.Router{
					SelectWithMeta: selectWithMeta,
					Input:          &forward.InputMeta{Type: entry.Type, Group: i},
					Tracker:        service.tracker,
					Traffic:        service.traffic,
				}
				address := entry.Options.ListenAddress()
				endpoint, err := entry.Options.Bind(ctx, router)
				if err != nil {
					service.Close()
					return nil, fmt.Errorf("input_groups[%d]: listen %s on %s: %w", i, entry.Type, address, err)
				}
				service.inputs = append(service.inputs, boundInput{
					group:    i,
					protocol: entry.Type,
					endpoint: endpoint,
				})
			}
		}
		if cfg.GeoOutputIndex != nil && store.HasDatasets() {
			geoIndex := *cfg.GeoOutputIndex
			if geoIndex < 0 || geoIndex >= len(cfg.Outputs) {
				service.Close()
				return nil, fmt.Errorf("geodata.output_key index %d out of range", geoIndex)
			}
			if cfg.Outputs[geoIndex].Type == config.OutputBlackhole {
				service.Close()
				return nil, fmt.Errorf("geodata.output_key references blackhole output %q", cfg.Outputs[geoIndex].Key)
			}
			outputs = append(outputs, geoIndex)
			geoRouter := forward.Router{
				Input: &forward.InputMeta{Type: "geodata", Group: -1, Internal: true},
				SelectWithMeta: func(request routing.Request) (strategy.Selection, forward.RouteMeta, error) {
					return service.outputs.selectOutput(geoIndex, strategy.Request{
						Protocol: request.Protocol,
						Host:     request.Destination.AddrString(),
					}), forward.RouteMeta{
						RuleIndex:  -1,
						OutputKey:  outputLogKey(cfg.Outputs, geoIndex),
						OutputType: cfg.Outputs[geoIndex].Type,
					}, nil
				},
			}
			store.SetDialContext(func(dialCtx context.Context, _, addr string) (net.Conn, error) {
				dst := M.ParseSocksaddr(addr)
				if err := service.outputs.waitTCPReady(dialCtx, geoIndex, dst.AddrString()); err != nil {
					return nil, err
				}
				return geoRouter.DialTCP(dialCtx, dst)
			})
		}
		service.outputs = newOutputGraph(cfg.DataDir, cfg.Outputs, outputs)
	}
	if cfg.ProbeServer != nil {
		srv, err := speedtest.Listen(ctx, *cfg.ProbeServer)
		if err != nil {
			service.Close()
			return nil, fmt.Errorf("probe_server: listen on %s: %w", cfg.ProbeServer.Listen, err)
		}
		service.probeServer = srv
	}
	if cfg.Control.Enabled && cfg.Control.Socket != "" {
		ctrlSrv, err := control.Listen(ctx, cfg.Control.Socket, service)
		if err != nil {
			service.Close()
			return nil, fmt.Errorf("control: %w", err)
		}
		service.control = ctrlSrv
	}
	return service, nil
}

func outputLogKey(outputs []config.Output, index int) string {
	if key := outputs[index].Key; key != "" {
		return key
	}
	return fmt.Sprintf("outputs[%d]", index)
}

func (s *Service) Addrs() []net.Addr {
	addresses := make([]net.Addr, 0, len(s.inputs))
	for _, entry := range s.inputs {
		addresses = append(addresses, entry.endpoint.Addr())
	}
	return addresses
}

func (s *Service) ProbeServerAddr() net.Addr {
	if s.probeServer == nil {
		return nil
	}
	return s.probeServer.Addr()
}

func (s *Service) ControlSocket() string {
	if s.control == nil {
		return ""
	}
	return s.control.SocketPath()
}

func (s *Service) Close() {
	for _, entry := range s.inputs {
		_ = entry.endpoint.Close()
	}
	if s.probeServer != nil {
		_ = s.probeServer.Close()
	}
	if s.control != nil {
		_ = s.control.Close()
	}
	if s.traffic != nil {
		if err := s.traffic.Close(); err != nil {
			slog.Warn("close traffic stats database failed", "error", err)
		}
	}
}

func (s *Service) Serve(ctx context.Context) error {
	defer s.Close()
	if s.outputs != nil {
		err := s.outputs.load(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return fmt.Errorf("load initial proxy outputs: %w", err)
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var workers sync.WaitGroup
	if s.outputs != nil {
		workers.Go(func() { s.outputs.run(ctx) })
	}
	if s.geodata != nil {
		err := s.geodata.Load(ctx)
		if ctx.Err() != nil {
			cancel()
			workers.Wait()
			return nil
		}
		if err != nil {
			cancel()
			workers.Wait()
			return err
		}
		workers.Go(func() { s.geodata.Run(ctx) })
	}

	var firstFailure error
	var failed sync.Once
	for _, entry := range s.inputs {
		slog.Info("proxy input listening", "type", entry.protocol, "address", entry.endpoint.Addr().String(), "input_group", entry.group)
		workers.Go(func() {
			err := entry.endpoint.Serve(ctx)
			if ctx.Err() != nil {
				return
			}
			if err == nil {
				err = errors.New("input stopped unexpectedly")
			}
			failed.Do(func() {
				firstFailure = fmt.Errorf("input_groups[%d]: serve %s on %s: %w", entry.group, entry.protocol, entry.endpoint.Addr(), err)
				cancel()
			})
		})
	}
	if s.probeServer != nil {
		cfg := s.probeServer.Config()
		slog.Info("probe server listening",
			"address", s.probeServer.Addr().String(),
			"max_conns", cfg.MaxConns,
			"max_download_bytes", cfg.MaxDownloadBytes.String(),
			"max_download_duration", cfg.MaxDownloadDuration,
			"max_upload_bytes", cfg.MaxUploadBytes.String(),
			"max_upload_duration", cfg.MaxUploadDuration,
			"max_ping_count", cfg.MaxPingCount,
			"idle_timeout", cfg.IdleTimeout,
		)
		workers.Go(func() {
			err := s.probeServer.Serve(ctx)
			if ctx.Err() != nil {
				return
			}
			if err == nil {
				err = errors.New("probe server stopped unexpectedly")
			}
			failed.Do(func() {
				firstFailure = fmt.Errorf("probe_server on %s: %w", s.probeServer.Addr(), err)
				cancel()
			})
		})
	}
	if s.control != nil {
		slog.Info("control server listening", "socket", s.control.SocketPath())
		workers.Go(func() {
			err := s.control.Serve(ctx)
			if ctx.Err() != nil {
				return
			}
			if err == nil {
				err = errors.New("control server stopped unexpectedly")
			}
			failed.Do(func() {
				firstFailure = fmt.Errorf("control server on %s: %w", s.control.SocketPath(), err)
				cancel()
			})
		})
	}
	if s.traffic != nil {
		tcfg := s.traffic.Config()
		slog.Info("traffic stats enabled",
			"database", tcfg.Database,
			"retention_days", tcfg.RetentionDays,
			"flush_interval", tcfg.FlushInterval,
		)
		workers.Go(func() { s.traffic.Run(ctx) })
	}
	workers.Wait()
	return firstFailure
}
