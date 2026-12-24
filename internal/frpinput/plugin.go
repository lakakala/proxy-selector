package frpinput

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	v1 "github.com/fatedier/frp/pkg/config/v1"
	frpplugin "github.com/fatedier/frp/pkg/plugin/client"
)

const streamPluginName = "proxy_selector_stream"

func init() {
	frpplugin.Register(streamPluginName, newStreamPlugin)
}

type streamPluginOptions struct {
	handle func(net.Conn)
}

func (o *streamPluginOptions) Complete() {}

func (o *streamPluginOptions) Clone() v1.ClientPluginOptions {
	if o == nil {
		return nil
	}
	copied := *o
	return &copied
}

type streamPlugin struct {
	handle func(net.Conn)
}

func newStreamPlugin(_ frpplugin.PluginContext, options v1.ClientPluginOptions) (frpplugin.Plugin, error) {
	opts, ok := options.(*streamPluginOptions)
	if !ok || opts == nil || opts.handle == nil {
		return nil, errors.New("frp stream plugin requires a connection handler")
	}
	return &streamPlugin{handle: opts.handle}, nil
}

func (p *streamPlugin) Name() string {
	return streamPluginName
}

func (p *streamPlugin) Handle(_ context.Context, connInfo *frpplugin.ConnectionInfo) {
	if connInfo == nil || connInfo.Conn == nil {
		return
	}
	conn := newPluginConn(connInfo)
	defer conn.Close()
	p.handle(conn)
}

// Close is intentionally a no-op because frpc tears down and recreates plugin
// instances across reconnects, while the downstream engine stays bound to Endpoint.Serve.
func (p *streamPlugin) Close() error {
	return nil
}

type pluginConn struct {
	rwc        io.ReadWriteCloser
	underlying net.Conn
	localAddr  net.Addr
	remoteAddr net.Addr

	closeOnce sync.Once
	closeErr  error
}

func newPluginConn(info *frpplugin.ConnectionInfo) *pluginConn {
	localAddr := info.DstAddr
	if localAddr == nil && info.UnderlyingConn != nil {
		localAddr = info.UnderlyingConn.LocalAddr()
	}
	if localAddr == nil {
		localAddr = frpAddr{network: "frp", addr: "frp"}
	}
	remoteAddr := info.SrcAddr
	if remoteAddr == nil && info.UnderlyingConn != nil {
		remoteAddr = info.UnderlyingConn.RemoteAddr()
	}
	if remoteAddr == nil {
		remoteAddr = frpAddr{network: "frp", addr: "unknown"}
	}
	return &pluginConn{
		rwc:        info.Conn,
		underlying: info.UnderlyingConn,
		localAddr:  localAddr,
		remoteAddr: remoteAddr,
	}
}

func (c *pluginConn) Read(p []byte) (int, error) {
	return c.rwc.Read(p)
}

func (c *pluginConn) Write(p []byte) (int, error) {
	return c.rwc.Write(p)
}

func (c *pluginConn) Close() error {
	c.closeOnce.Do(func() {
		err := c.rwc.Close()
		if c.underlying != nil {
			if u, ok := c.rwc.(net.Conn); !ok || u != c.underlying {
				if uErr := c.underlying.Close(); err == nil {
					err = uErr
				}
			}
		}
		c.closeErr = err
	})
	return c.closeErr
}

func (c *pluginConn) LocalAddr() net.Addr {
	return c.localAddr
}

func (c *pluginConn) RemoteAddr() net.Addr {
	return c.remoteAddr
}

func (c *pluginConn) SetDeadline(t time.Time) error {
	if c.underlying != nil {
		return c.underlying.SetDeadline(t)
	}
	if nc, ok := c.rwc.(net.Conn); ok {
		return nc.SetDeadline(t)
	}
	return nil
}

func (c *pluginConn) SetReadDeadline(t time.Time) error {
	if c.underlying != nil {
		return c.underlying.SetReadDeadline(t)
	}
	if nc, ok := c.rwc.(net.Conn); ok {
		return nc.SetReadDeadline(t)
	}
	return nil
}

func (c *pluginConn) SetWriteDeadline(t time.Time) error {
	if c.underlying != nil {
		return c.underlying.SetWriteDeadline(t)
	}
	if nc, ok := c.rwc.(net.Conn); ok {
		return nc.SetWriteDeadline(t)
	}
	return nil
}
