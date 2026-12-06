package outbound

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/sagernet/sing/common/bufio"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/common/varbin"
	"github.com/sagernet/sing/protocol/socks/socks5"

	"proxy-selector/internal/subscription"
)

func TestSOCKS5UDPAssociationClosesWhenControlConnectionEnds(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	relay, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer relay.Close()
	stopControl := make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	negotiated := make(chan error, 1)
	go func() {
		control, err := listener.Accept()
		if err != nil {
			negotiated <- err
			return
		}
		defer control.Close()
		stop := context.AfterFunc(ctx, func() { _ = control.Close() })
		defer stop()
		bind := M.SocksaddrFrom(netip.IPv4Unspecified(), uint16(relay.LocalAddr().(*net.UDPAddr).Port))
		err = acceptSOCKS5UDP(control, bind)
		negotiated <- err
		if err == nil {
			select {
			case <-stopControl:
			case <-ctx.Done():
			}
		}
	}()

	node, err := (subscription.SOCKS5Options{Server: listener.Addr().String()}).Node()
	if err != nil {
		t.Fatal(err)
	}
	outbound, err := New(ctx, node)
	if err != nil {
		t.Fatal(err)
	}
	dst := M.ParseSocksaddr("target.example.test:53")
	conn, err := outbound.Dialer.DialUDP(ctx, dst)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := <-negotiated; err != nil {
		t.Fatal(err)
	}
	_ = relay.SetDeadline(time.Now().Add(time.Second))
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	payload := []byte("datagram")
	if n, err := conn.WriteTo(payload, dst); err != nil || n != len(payload) {
		t.Fatalf("WriteTo returned %d, %v", n, err)
	}

	var raw [1024]byte
	n, client, err := relay.ReadFromUDP(raw[:])
	if err != nil {
		t.Fatal(err)
	}
	if n < 4 || !bytes.Equal(raw[:3], []byte{0, 0, 0}) {
		t.Fatalf("malformed SOCKS5 UDP packet %x", raw[:n])
	}
	reader := bytes.NewReader(raw[3:n])
	if got, err := M.SocksaddrSerializer.ReadAddrPort(reader); err != nil || got != dst {
		t.Fatalf("wire destination = %v, %v", got, err)
	}

	// A fragment is discarded. The next complete packet retains its domain
	// address and is read into a buffer the size of the application payload.
	raw[2] = 1
	if _, err := relay.WriteToUDP(raw[:n], client); err != nil {
		t.Fatal(err)
	}
	raw[2] = 0
	if _, err := relay.WriteToUDP(raw[:n], client); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, len(payload))
	n, sender, err := conn.ReadFrom(data)
	if err != nil || M.SocksaddrFromNet(sender) != dst || n != len(payload) || !bytes.Equal(data, payload) {
		t.Fatalf("ReadFrom returned %q from %v, %v", data, sender, err)
	}
	close(stopControl)
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	if _, _, err := conn.ReadFrom(data); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("packet connection stayed open after control EOF: %v", err)
	}
}

func acceptSOCKS5UDP(control net.Conn, bind M.Socksaddr) error {
	reader := varbin.StubReader(control)
	auth, err := socks5.ReadAuthRequest(reader)
	if err != nil {
		return err
	}
	if !bytes.Equal(auth.Methods, []byte{socks5.AuthTypeNotRequired}) {
		return fmt.Errorf("unexpected authentication methods: %v", auth.Methods)
	}
	if err := socks5.WriteAuthResponse(control, socks5.AuthResponse{Method: socks5.AuthTypeNotRequired}); err != nil {
		return err
	}
	request, err := socks5.ReadRequest(reader)
	if err != nil {
		return err
	}
	if request.Command != socks5.CommandUDPAssociate || !request.Destination.Addr.IsUnspecified() || request.Destination.Port != 0 {
		return fmt.Errorf("unexpected UDP association request: %v", request)
	}
	return socks5.WriteResponse(control, socks5.Response{ReplyCode: socks5.ReplyCodeSuccess, Bind: bind})
}

func TestSOCKS5DetourUsesServerHostForUnspecifiedRelay(t *testing.T) {
	control, server := net.Pipe()
	defer server.Close()
	defer control.Close()
	const relayPort = 1998
	negotiated := make(chan error, 1)
	go func() { negotiated <- acceptSOCKS5UDP(server, M.SocksaddrFrom(netip.IPv6Unspecified(), relayPort)) }()

	local, peer := net.Pipe()
	defer local.Close()
	defer peer.Close()
	endpoint := M.ParseSocksaddr("inside-relay.example.test:1080")
	relay := M.ParseSocksaddrHostPort(endpoint.Fqdn, relayPort)
	previous := &socks5DetourFixture{control: control, packets: bufio.NewUnbindPacketConnWithAddr(local, relay)}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	node, err := New(ctx, subscription.Node{Type: subscription.TypeSOCKS5, Host: endpoint.Fqdn, Port: endpoint.Port})
	if err != nil {
		t.Fatal(err)
	}
	conn, err := node.Via(previous).DialUDP(ctx, M.ParseSocksaddr("target.example.test:53"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := <-negotiated; err != nil {
		t.Fatal(err)
	}
	if previous.tcp != endpoint || previous.udp != relay {
		t.Fatalf("previous hop dialed TCP %s and UDP %s, want %s and %s", previous.tcp, previous.udp, endpoint, relay)
	}
}

type socks5DetourFixture struct {
	control  net.Conn
	packets  net.PacketConn
	tcp, udp M.Socksaddr
}

func (d *socks5DetourFixture) DialTCP(_ context.Context, dst M.Socksaddr) (net.Conn, error) {
	d.tcp = dst
	return d.control, nil
}

func (d *socks5DetourFixture) DialUDP(_ context.Context, dst M.Socksaddr) (net.PacketConn, error) {
	d.udp = dst
	return d.packets, nil
}
