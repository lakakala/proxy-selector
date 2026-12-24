package frpinput

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/fatedier/frp/client"
	"github.com/fatedier/frp/pkg/config/source"
	"github.com/fatedier/frp/pkg/config/types"
	v1 "github.com/fatedier/frp/pkg/config/v1"

	"proxy-selector/internal/input"
)

// HandlerFactory initializes the protocol handler (such as a VMess engine) for
// one Endpoint.Serve run and returns a synchronous per-connection handler along
// with a cleanup function invoked after the frpc service stops.
type HandlerFactory func(ctx context.Context) (handle func(net.Conn), closeFn func() error, err error)

type frpAddr struct {
	network string
	addr    string
}

func (a frpAddr) Network() string { return a.network }
func (a frpAddr) String() string  { return a.addr }

var (
	_ input.Endpoint       = (*Endpoint)(nil)
	_ input.StatusReporter = (*Endpoint)(nil)
)

// Endpoint manages an embedded frpc TCP proxy lifecycle bound to a downstream handler.
type Endpoint struct {
	cfg                Config
	defaultProxyPrefix string
	factory            HandlerFactory
	addr               frpAddr

	mu         sync.RWMutex
	cancel     context.CancelFunc
	frpService *client.Service
	closed     bool
}

func NewEndpoint(cfg Config, defaultProxyPrefix string, factory HandlerFactory) (*Endpoint, error) {
	if factory == nil {
		return nil, errInvalidHandler
	}
	if err := cfg.Validate("frp"); err != nil {
		return nil, err
	}
	return &Endpoint{
		cfg:                cfg,
		defaultProxyPrefix: defaultProxyPrefix,
		factory:            factory,
		addr: frpAddr{
			network: "frp",
			addr:    cfg.ListenAddress(defaultProxyPrefix),
		},
	}, nil
}

func (e *Endpoint) Addr() net.Addr {
	return e.addr
}

func (e *Endpoint) Status() input.Status {
	e.mu.RLock()
	svc := e.frpService
	closed := e.closed
	e.mu.RUnlock()

	if closed {
		return input.Status{State: "closed"}
	}
	if svc == nil {
		return input.Status{State: "connecting"}
	}
	ws, ok := svc.StatusExporter().GetProxyStatus(e.cfg.EffectiveProxyName(e.defaultProxyPrefix))
	if !ok || ws == nil {
		return input.Status{State: "connecting"}
	}
	state := ws.Phase
	if state == "" {
		state = "connecting"
	}
	return input.Status{
		State: state,
		Error: ws.Err,
	}
}

func (e *Endpoint) Close() error {
	e.mu.Lock()
	e.closed = true
	cancel := e.cancel
	svc := e.frpService
	e.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if svc != nil {
		svc.Close()
	}
	return nil
}

func (e *Endpoint) Serve(ctx context.Context) error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	serveCtx, cancel := context.WithCancel(ctx)
	e.cancel = cancel
	e.mu.Unlock()
	defer cancel()

	handle, closeHandler, err := e.factory(serveCtx)
	if err != nil {
		return err
	}
	defer func() {
		if closeHandler != nil {
			_ = closeHandler()
		}
	}()

	svc, err := e.buildService(handle)
	if err != nil {
		return err
	}

	e.mu.Lock()
	if e.closed || serveCtx.Err() != nil {
		e.mu.Unlock()
		svc.Close()
		return nil
	}
	e.frpService = svc
	e.mu.Unlock()

	stopFRP := context.AfterFunc(serveCtx, func() { svc.Close() })
	defer func() {
		stopFRP()
		svc.Close()
		e.mu.Lock()
		if e.frpService == svc {
			e.frpService = nil
		}
		e.mu.Unlock()
	}()

	err = svc.Run(serveCtx)
	if ctx.Err() != nil || serveCtx.Err() != nil {
		return nil
	}
	return err
}

func (e *Endpoint) buildService(handle func(net.Conn)) (*client.Service, error) {
	host, port, err := parseServerAddress(e.cfg.Server, "frp.server")
	if err != nil {
		return nil, err
	}

	commonCfg := &v1.ClientCommonConfig{
		ServerAddr:    host,
		ServerPort:    port,
		User:          e.cfg.User,
		LoginFailExit: boolPtr(false),
		Auth: v1.AuthClientConfig{
			Method: v1.AuthMethodToken,
			Token:  e.cfg.Token,
		},
		Transport: v1.ClientTransportConfig{
			Protocol:                e.cfg.Transport.EffectiveProtocol(),
			TCPMux:                  boolPtr(e.cfg.Transport.TCPMuxEnabled()),
			TCPMuxKeepaliveInterval: int64(e.cfg.Transport.TCPMuxKeepaliveInterval / time.Second),
			PoolCount:               e.cfg.Transport.PoolCount,
			DialServerTimeout:       int64(e.cfg.Transport.DialServerTimeout / time.Second),
			DialServerKeepAlive:     int64(e.cfg.Transport.DialServerKeepalive / time.Second),
			HeartbeatInterval:       int64(e.cfg.Transport.HeartbeatInterval / time.Second),
			HeartbeatTimeout:        int64(e.cfg.Transport.HeartbeatTimeout / time.Second),
			TLS: v1.TLSClientConfig{
				Enable:                    boolPtr(e.cfg.Transport.TLS.Enabled()),
				DisableCustomTLSFirstByte: boolPtr(e.cfg.Transport.TLS.DisableCustomTLSFirstByteEnabled()),
				TLSConfig: v1.TLSConfig{
					CertFile:      e.cfg.Transport.TLS.CertFile,
					KeyFile:       e.cfg.Transport.TLS.KeyFile,
					TrustedCaFile: e.cfg.Transport.TLS.TrustedCAFile,
					ServerName:    e.cfg.Transport.TLS.ServerName,
				},
			},
		},
	}

	var bw types.BandwidthQuantity
	if e.cfg.Transport.BandwidthLimit != "" {
		bw, err = types.NewBandwidthQuantity(e.cfg.Transport.BandwidthLimit)
		if err != nil {
			return nil, fmt.Errorf("parse frp bandwidth_limit: %w", err)
		}
	}

	proxyCfg := &v1.TCPProxyConfig{
		ProxyBaseConfig: v1.ProxyBaseConfig{
			Name: e.cfg.EffectiveProxyName(e.defaultProxyPrefix),
			Type: string(v1.ProxyTypeTCP),
			Transport: v1.ProxyTransport{
				UseEncryption:      e.cfg.Transport.UseEncryption,
				UseCompression:     e.cfg.Transport.UseCompression,
				BandwidthLimit:     bw,
				BandwidthLimitMode: e.cfg.Transport.BandwidthLimitMode,
			},
			ProxyBackend: v1.ProxyBackend{
				Plugin: v1.TypedClientPluginOptions{
					Type: streamPluginName,
					ClientPluginOptions: &streamPluginOptions{
						handle: handle,
					},
				},
			},
		},
		RemotePort: e.cfg.RemotePort,
	}

	cfgSource := source.NewConfigSource()
	if err := cfgSource.ReplaceAll([]v1.ProxyConfigurer{proxyCfg}, nil); err != nil {
		return nil, fmt.Errorf("configure frp proxy source: %w", err)
	}
	aggregator := source.NewAggregator(cfgSource)

	return client.NewService(client.ServiceOptions{
		Common:                 commonCfg,
		ConfigSourceAggregator: aggregator,
		// Always dial frps directly regardless of ambient http_proxy env vars.
		ConnectorCreator: directConnectorCreator,
	})
}

func directConnectorCreator(ctx context.Context, cfg *v1.ClientCommonConfig) client.Connector {
	copied := *cfg
	copied.Transport.ProxyURL = ""
	return client.NewConnector(ctx, &copied)
}
