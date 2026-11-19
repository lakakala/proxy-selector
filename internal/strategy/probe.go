package strategy

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	M "github.com/sagernet/sing/common/metadata"
	"golang.org/x/net/dns/dnsmessage"

	"proxy-selector/internal/outbound"
)

type ProbeOptions struct {
	Interval time.Duration `yaml:"interval"`
	Timeout  time.Duration `yaml:"timeout"`
	TCPURL   string        `yaml:"tcp_url"`
	UDPDNS   string        `yaml:"udp_dns"`
}

func DefaultProbeOptions() ProbeOptions {
	return ProbeOptions{
		Interval: time.Minute,
		Timeout:  5 * time.Second,
		TCPURL:   "https://www.gstatic.com/generate_204",
		UDPDNS:   "1.1.1.1:53",
	}
}

func (p ProbeOptions) validate() (netip.AddrPort, error) {
	if p.Interval <= 0 || p.Timeout <= 0 {
		return netip.AddrPort{}, errors.New("selection.options.probe interval and timeout must be positive")
	}
	u, err := url.Parse(p.TCPURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return netip.AddrPort{}, errors.New("selection.options.probe.tcp_url must be an HTTP(S) URL")
	}
	dns, err := netip.ParseAddrPort(p.UDPDNS)
	if err != nil || dns.Port() == 0 || dns.Addr().Zone() != "" {
		return netip.AddrPort{}, errors.New("selection.options.probe.udp_dns must be an IP address and port")
	}
	return netip.AddrPortFrom(dns.Addr().Unmap(), dns.Port()), nil
}

func (p *probePool) measure(ctx context.Context, dialer outbound.Dialer, protocol Protocol) (time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, p.options.Timeout)
	defer cancel()
	start := time.Now()
	var err error
	if protocol == TCP {
		err = probeHTTP(ctx, dialer, p.options.TCPURL)
	} else {
		err = probeDNS(ctx, dialer, p.dns)
	}
	return time.Since(start), err
}

func probeHTTP(ctx context.Context, dialer outbound.Dialer, target string) error {
	transport := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(_ context.Context, _ string, addr string) (net.Conn, error) {
			return dialer.DialTCP(ctx, M.ParseSocksaddr(addr))
		},
	}
	defer transport.CloseIdleConnections()
	client := http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return errors.New("invalid HTTP probe request")
	}
	resp, err := client.Do(req)
	if err != nil {
		var requestErr *url.Error
		if errors.As(err, &requestErr) {
			return requestErr.Err
		}
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP probe received status %d", resp.StatusCode)
	}
	return nil
}

func probeDNS(ctx context.Context, dialer outbound.Dialer, dns netip.AddrPort) error {
	var transaction [2]byte
	rand.Read(transaction[:])
	question := dnsmessage.Question{
		Name:  dnsmessage.MustNewName("example.com."),
		Type:  dnsmessage.TypeA,
		Class: dnsmessage.ClassINET,
	}
	query := dnsmessage.Message{
		Header: dnsmessage.Header{
			ID:               binary.BigEndian.Uint16(transaction[:]),
			RecursionDesired: true,
		},
		Questions: []dnsmessage.Question{question},
	}
	packet, err := query.Pack()
	if err != nil {
		return err
	}

	dst := M.SocksaddrFromNetIP(dns)
	conn, err := dialer.DialUDP(ctx, dst)
	if err != nil {
		return err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return err
		}
	}
	if _, err := conn.WriteTo(packet, dst); err != nil {
		return err
	}

	var buf [4096]byte
	for {
		n, from, err := conn.ReadFrom(buf[:])
		if err != nil {
			return err
		}
		if M.SocksaddrFromNet(from).Unwrap() != dst {
			continue
		}
		var reply dnsmessage.Message
		if err := reply.Unpack(buf[:n]); err != nil {
			continue
		}
		if reply.ID != query.ID || !reply.Response || reply.OpCode != query.OpCode || len(reply.Questions) != 1 {
			continue
		}
		got := reply.Questions[0]
		if got.Type != question.Type || got.Class != question.Class ||
			!strings.EqualFold(got.Name.String(), question.Name.String()) {
			continue
		}
		if reply.Truncated || reply.RCode != dnsmessage.RCodeSuccess {
			return fmt.Errorf("DNS probe failed with response code %d (truncated=%t)", reply.RCode, reply.Truncated)
		}
		return nil
	}
}
