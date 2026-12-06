package tproxy

import (
	"errors"
	"net"
	"net/netip"
	"testing"

	"github.com/sagernet/sing/common/control"
	"golang.org/x/sys/unix"

	"proxy-selector/internal/forward"
)

func TestBindRollsBackTCPWhenUDPPortIsOccupied(t *testing.T) {
	udp, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	address := udp.LocalAddr().(*net.UDPAddr).AddrPort()
	cfg := DefaultConfig()
	bound, err := cfg.bind(t.Context(), forward.Router{}, address, net.ListenConfig{})
	if bound != nil {
		_ = bound.Close()
	}
	if !errors.Is(err, unix.EADDRINUSE) {
		t.Fatalf("bind error = %v, want EADDRINUSE from UDP", err)
	}
	tcp, err := net.Listen("tcp4", address.String())
	if err != nil {
		t.Fatalf("the TCP socket from the failed bind is still in use: %v", err)
	}
	_ = tcp.Close()
}

func TestUDPInputAllowsReplyAddressReuseWithoutSharingListeners(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Network = "udp"
	address := netip.AddrPortFrom(netip.IPv4Unspecified(), 0)
	bound, err := cfg.bind(t.Context(), forward.Router{}, address, net.ListenConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer bound.Close()
	if bound.tcp != nil {
		t.Fatal("UDP-only input also bound TCP")
	}
	address = bound.Addr().(*net.UDPAddr).AddrPort()
	duplicate, err := cfg.bind(t.Context(), forward.Router{}, address, net.ListenConfig{})
	if duplicate != nil {
		_ = duplicate.Close()
	}
	if !errors.Is(err, unix.EADDRINUSE) {
		t.Fatalf("duplicate UDP input bind error = %v, want EADDRINUSE", err)
	}
	listen := net.ListenConfig{Control: control.ReuseAddrOnly()}
	reply, err := listen.ListenPacket(t.Context(), "udp4", netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), address.Port()).String())
	if err != nil {
		t.Fatalf("a reply socket could not reuse the listener port: %v", err)
	}
	_ = reply.Close()
}
