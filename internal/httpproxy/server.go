// Package httpproxy implements a client-facing HTTP forward proxy.
package httpproxy

import (
	"context"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"strconv"
	"strings"
	"sync"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/forward"
	"proxy-selector/internal/input"
)

type Config struct {
	Listen            string        `yaml:"listen"`
	Username          string        `yaml:"username"`
	Password          string        `yaml:"password"`
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout"`
}

func DefaultConfig() Config {
	return Config{
		Listen:            "127.0.0.1:8080",
		ReadHeaderTimeout: 10 * time.Second,
	}
}

func (c Config) ListenAddress() string {
	return c.Listen
}

func (c Config) Validate() error {
	if err := input.ValidateListener("http", c.Listen, c.Username, c.Password); err != nil {
		return err
	}
	if c.ReadHeaderTimeout <= 0 {
		return errors.New("http.read_header_timeout must be positive")
	}
	if strings.Contains(c.Username, ":") {
		return errors.New("http.username cannot contain a colon")
	}
	return nil
}

func (c Config) Bind(ctx context.Context, router forward.Router) (input.Endpoint, error) {
	server := &Server{Config: c, Router: router}
	return input.BindTCP(ctx, c.Listen, server.Serve)
}

type Server struct {
	Config
	Router forward.Router
}

func (s *Server) Serve(ctx context.Context, listener net.Listener) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	transport := s.transport(ctx)
	defer transport.CloseIdleConnections()
	proxy := s.forwardProxy(transport)

	var handlerLock sync.Mutex
	var handlers sync.WaitGroup
	server := &http.Server{
		ReadHeaderTimeout:            s.ReadHeaderTimeout,
		DisableGeneralOptionsHandler: true,
		BaseContext:                  func(net.Listener) context.Context { return ctx },
		Handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			handlerLock.Lock()
			if ctx.Err() != nil {
				handlerLock.Unlock()
				return
			}
			handlers.Add(1)
			handlerLock.Unlock()
			defer handlers.Done()
			s.handle(w, req, proxy)
		}),
	}

	closed := make(chan struct{})
	context.AfterFunc(ctx, func() {
		_ = server.Close()
		close(closed)
	})
	err := server.Serve(listener)
	canceled := ctx.Err() != nil
	cancel()
	<-closed
	// After cancellation no handler can join the group. Synchronize with
	// handlers that were admitted before cancellation, including tunnels.
	handlerLock.Lock()
	handlerLock.Unlock()
	handlers.Wait()
	if canceled {
		return nil
	}
	return err
}

func (s *Server) transport(serviceCtx context.Context) originTransport {
	return originTransport{&http.Transport{
		DisableKeepAlives:      true,
		DisableCompression:     true,
		MaxResponseHeaderBytes: maxOriginHeaderBytes,
		DialContext: func(ctx context.Context, _, address string) (net.Conn, error) {
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			stop := context.AfterFunc(serviceCtx, cancel)
			defer stop()
			upstream, err := s.Router.DialTCP(ctx, M.ParseSocksaddr(address))
			if err != nil {
				return nil, err
			}
			return &originConn{Conn: upstream}, nil
		},
	}}
}

func forwardProxy(transport http.RoundTripper) *httputil.ReverseProxy {
	return (&Server{}).forwardProxy(transport)
}

func (s *Server) forwardProxy(transport http.RoundTripper) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Transport: transport,
		Rewrite: func(request *httputil.ProxyRequest) {
			request.Out.RequestURI = ""
			request.Out.Host = request.In.URL.Host
			request.Out.URL.RawQuery = request.In.URL.RawQuery
			request.Out.Header.Del("Proxy-Authentication-Info")
			addVia(request.Out.Header, request.In.ProtoMajor, request.In.ProtoMinor)
		},
		ModifyResponse: func(response *http.Response) error {
			response.Header.Del("Proxy-Authenticate")
			response.Header.Del("Proxy-Authorization")
			response.Header.Del("Proxy-Authentication-Info")
			addVia(response.Header, response.ProtoMajor, response.ProtoMinor)
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, req *http.Request, err error) {
			if errors.Is(err, forward.ErrBlackhole) {
				panic(http.ErrAbortHandler)
			}
			if !forward.IsLogged(err) {
				s.Router.LogDebug("HTTP proxy request failed",
					forward.SourceFromString(req.RemoteAddr),
					"http",
					"http_method", req.Method,
					"destination", req.URL.Host,
					"error", err,
				)
			}
			http.Error(w, "unable to reach upstream", http.StatusBadGateway)
		},
	}
}

func addVia(header http.Header, major, minor int) {
	header.Add("Via", fmt.Sprintf("%d.%d proxy-selector", major, minor))
}

func (s *Server) handle(w http.ResponseWriter, request *http.Request, proxy http.Handler) {
	source := forward.SourceFromString(request.RemoteAddr)
	if !s.authorized(request.Header.Get("Proxy-Authorization")) {
		s.Router.LogAuthFailure(source, "http", request.Method, "invalid credentials")
		w.Header().Set("Proxy-Authenticate", `Basic realm="proxy-selector"`)
		http.Error(w, "proxy authentication required", http.StatusProxyAuthRequired)
		return
	}
	reqCtx := forward.WithRequestMeta(request.Context(), forward.RequestMeta{
		Source:        source,
		InputProtocol: "http",
		Username:      s.Username,
		HTTPMethod:    request.Method,
	})
	request = request.WithContext(reqCtx)
	if request.Method == http.MethodConnect {
		s.connect(w, request)
		return
	}
	target := request.URL
	if target.Scheme != "http" || target.Hostname() == "" || target.User != nil {
		http.Error(w, "a valid absolute HTTP URL is required", http.StatusBadRequest)
		return
	}
	if port := target.Port(); port != "" && numericPort(port) == 0 {
		http.Error(w, "invalid target port", http.StatusBadRequest)
		return
	}
	proxy.ServeHTTP(w, request)
}

func (s *Server) authorized(header string) bool {
	if s.Username == "" {
		return true
	}
	scheme, payload, ok := strings.Cut(header, " ")
	if !ok || !strings.EqualFold(scheme, "Basic") {
		return false
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(payload))
	if err != nil {
		return false
	}
	username, password, ok := strings.Cut(string(decoded), ":")
	if !ok {
		return false
	}
	userOK := subtle.ConstantTimeCompare([]byte(username), []byte(s.Username))
	passwordOK := subtle.ConstantTimeCompare([]byte(password), []byte(s.Password))
	return userOK&passwordOK == 1
}

func numericPort(value string) uint16 {
	port, err := strconv.ParseUint(value, 10, 16)
	if err != nil {
		return 0
	}
	return uint16(port)
}

func (s *Server) connect(w http.ResponseWriter, request *http.Request) {
	host, portText, err := net.SplitHostPort(request.URL.Host)
	port := numericPort(portText)
	if err != nil || host == "" || port == 0 || request.URL.Host != request.RequestURI || request.ContentLength != 0 {
		http.Error(w, "CONNECT requires a host and port", http.StatusBadRequest)
		return
	}

	ctx := request.Context()
	dst := M.ParseSocksaddrHostPort(host, port)
	upstream, err := s.Router.DialTCP(ctx, dst)
	if errors.Is(err, forward.ErrBlackhole) {
		panic(http.ErrAbortHandler)
	}
	if err != nil {
		if !forward.IsLogged(err) {
			s.Router.LogDebug("HTTP CONNECT failed", forward.SourceFromString(request.RemoteAddr), "http", "http_method", request.Method, "destination", dst.String(), "error", err)
		}
		http.Error(w, "unable to reach upstream", http.StatusBadGateway)
		return
	}
	defer upstream.Close()
	client, buffered, err := http.NewResponseController(w).Hijack()
	if err != nil {
		s.Router.LogDebug("HTTP CONNECT hijack failed", forward.SourceFromString(request.RemoteAddr), "http", "http_method", request.Method, "destination", dst.String(), "error", err)
		if errors.Is(err, http.ErrNotSupported) {
			http.Error(w, "CONNECT requires HTTP/1.x", http.StatusHTTPVersionNotSupported)
		}
		return
	}
	defer client.Close()
	stop := context.AfterFunc(ctx, func() { _ = client.Close() })
	defer stop()
	if err := client.SetDeadline(time.Time{}); err != nil {
		return
	}
	if _, err := buffered.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
		return
	}
	if err := buffered.Flush(); err != nil {
		return
	}
	forward.RelayTCP(ctx, client, upstream, buffered.Reader)
}
