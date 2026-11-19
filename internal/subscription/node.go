// Package subscription loads Shadowsocks and VLESS share links.
package subscription

import (
	"fmt"
	"net"
	"strconv"
)

// Node types.
const (
	TypeShadowsocks = "shadowsocks"
	TypeVLESS       = "vless"
)

// Node is one upstream proxy parsed out of a subscription.
type Node struct {
	Name string
	Type string
	Host string
	Port uint16

	// Shadowsocks
	Method   string
	Password string

	// VLESS
	UUID        string
	Flow        string
	Security    string // "reality", "tls" or "" for none
	SNI         string
	Fingerprint string
	PublicKey   string
	ShortID     string
	Transport   string // only "tcp" is supported
}

func (n Node) Endpoint() string {
	return net.JoinHostPort(n.Host, strconv.Itoa(int(n.Port)))
}

// Key identifies a connection configuration independently of its display name.
func (n Node) Key() Node {
	n.Name = ""
	return n
}

func (n Node) Label() string {
	if n.Name != "" {
		return n.Name
	}
	return n.Endpoint()
}

// Validate reports whether the node carries everything its type needs.
func (n Node) Validate() error {
	if n.Host == "" || n.Port == 0 {
		return fmt.Errorf("subscription: node %q: missing host or port", n.Name)
	}
	switch n.Type {
	case TypeShadowsocks:
		if n.Method == "" {
			return fmt.Errorf("subscription: node %q: missing shadowsocks method", n.Label())
		}
		if n.Password == "" {
			return fmt.Errorf("subscription: node %q: missing shadowsocks password", n.Label())
		}
	case TypeVLESS:
		if n.UUID == "" {
			return fmt.Errorf("subscription: node %q: missing vless uuid", n.Label())
		}
		if n.Security == "reality" {
			if n.PublicKey == "" {
				return fmt.Errorf("subscription: node %q: reality requires pbk", n.Label())
			}
			if n.SNI == "" {
				return fmt.Errorf("subscription: node %q: reality requires sni", n.Label())
			}
		}
		if n.Transport != "" && n.Transport != "tcp" {
			return fmt.Errorf("subscription: node %q: unsupported transport %q (only tcp)", n.Label(), n.Transport)
		}
	default:
		return fmt.Errorf("subscription: node %q: unknown type %q", n.Label(), n.Type)
	}
	return nil
}
