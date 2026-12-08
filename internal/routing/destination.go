package routing

import (
	"context"
	"math/rand/v2"
	"net"
	"net/netip"
	"strings"
	"time"

	M "github.com/sagernet/sing/common/metadata"
)

const dnsTimeout = 5 * time.Second

type IPResolver interface {
	LookupNetIP(context.Context, string, string) ([]netip.Addr, error)
}

type ipResolution struct {
	address   netip.Addr
	attempted bool
}

// TargetIP returns the literal or resolved address used for this route lookup.
// A no-resolve rule can use an existing result without triggering a lookup.
func (r Request) TargetIP(noResolve bool) netip.Addr {
	if r.ip == nil {
		return LiteralIP(r.Destination)
	}
	if r.ip.address.IsValid() || noResolve || r.ip.attempted || r.Destination.Fqdn == "" {
		return r.ip.address
	}
	r.ip.attempted = true
	ctx := r.Context
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, dnsTimeout)
	defer cancel()
	if ctx.Err() != nil {
		return netip.Addr{}
	}
	resolver := r.Resolver
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	if ips, err := resolver.LookupNetIP(ctx, "ip", r.Destination.Fqdn); err == nil {
		r.ip.address = preferredIP(ips)
	}
	return r.ip.address
}

func preferredIP(ips []netip.Addr) netip.Addr {
	var v4, v6 []netip.Addr
	for _, ip := range ips {
		ip = ip.Unmap().WithZone("")
		if ip.Is4() {
			v4 = append(v4, ip)
		} else if ip.Is6() {
			v6 = append(v6, ip)
		}
	}
	if len(v4) != 0 {
		return v4[rand.IntN(len(v4))]
	}
	if len(v6) != 0 {
		return v6[rand.IntN(len(v6))]
	}
	return netip.Addr{}
}

func (r Request) Domain() string {
	if LiteralIP(r.Destination).IsValid() {
		return ""
	}
	return NormalizeDomain(r.Destination.Fqdn)
}

func NormalizeDomain(domain string) string {
	return strings.ToLower(strings.TrimSuffix(domain, "."))
}

// LiteralIP returns the destination's unmapped literal IP if it does not require DNS resolution.
func LiteralIP(destination M.Socksaddr) netip.Addr {
	ip := destination.Addr
	if !ip.IsValid() {
		ip, _ = netip.ParseAddr(strings.TrimSuffix(destination.Fqdn, "."))
	}
	return ip.Unmap().WithZone("")
}
