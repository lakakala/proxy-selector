package tproxy

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"

	M "github.com/sagernet/sing/common/metadata"

	"proxy-selector/internal/forward"
)

func (e *endpoint) serveTCP(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	var streams sync.WaitGroup
	defer func() {
		cancel()
		streams.Wait()
	}()
	for {
		client, err := e.tcp.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("accept TPROXY TCP connection: %w", err)
		}
		streams.Go(func() {
			defer client.Close()
			if err := e.forwardTCP(ctx, client); err != nil && !forward.IsLogged(err) && ctx.Err() == nil {
				e.router.LogDebug("TPROXY TCP forwarding failed", forward.SourceFromAddr(client.RemoteAddr()), "tproxy", "destination", client.LocalAddr().String(), "error", err)
			}
		})
	}
}

func (e *endpoint) forwardTCP(ctx context.Context, client net.Conn) error {
	destination := M.SocksaddrFromNet(client.LocalAddr()).Unwrap()
	if !destination.IsIP() || destination.Addr.IsUnspecified() || destination.Port == 0 {
		return errors.New("invalid TPROXY TCP original destination")
	}
	reqCtx := forward.WithRequestMeta(ctx, forward.RequestMeta{
		Source:        forward.SourceFromAddr(client.RemoteAddr()),
		InputProtocol: "tproxy",
	})
	upstream, err := e.router.DialTCP(reqCtx, destination)
	if errors.Is(err, forward.ErrBlackhole) {
		return nil
	}
	if err != nil {
		return err
	}
	forward.RelayTCP(ctx, client, upstream, client)
	return nil
}
