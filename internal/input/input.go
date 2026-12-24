// Package input defines the common lifecycle for client-facing proxy servers.
package input

import (
	"context"
	"fmt"
	"net"
	"strconv"

	"proxy-selector/internal/forward"
)

type Endpoint interface {
	Addr() net.Addr
	Serve(context.Context) error
	Close() error
}

// Status describes the runtime connection state of an asynchronous input endpoint.
type Status struct {
	State string
	Error string
}

// StatusReporter may be implemented by Endpoints that maintain external
// connections (such as frp_vmess) to expose runtime health via the control plane.
type StatusReporter interface {
	Status() Status
}

type Options interface {
	ListenAddress() string
	Validate() error
	Bind(context.Context, forward.Router) (Endpoint, error)
}

type Entry struct {
	Type    string
	Options Options
}

type tcpEndpoint struct {
	net.Listener
	serve func(context.Context, net.Listener) error
}

func (e *tcpEndpoint) Serve(ctx context.Context) error { return e.serve(ctx, e.Listener) }

func BindTCP(ctx context.Context, address string, serve func(context.Context, net.Listener) error) (Endpoint, error) {
	var config net.ListenConfig
	listener, err := config.Listen(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}
	return &tcpEndpoint{Listener: listener, serve: serve}, nil
}

func ValidateListener(protocol, listen, username, password string) error {
	_, port, err := net.SplitHostPort(listen)
	if err != nil {
		return fmt.Errorf("%s.listen must be a host:port address", protocol)
	}
	if _, err := strconv.ParseUint(port, 10, 16); err != nil {
		return fmt.Errorf("%s.listen must specify a numeric port", protocol)
	}
	if (username == "") != (password == "") {
		return fmt.Errorf("%s.username and %s.password must be set together", protocol, protocol)
	}
	return nil
}
