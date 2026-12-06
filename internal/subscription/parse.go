package subscription

import (
	"encoding/base64"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
)

// Decode turns raw subscription bytes into the list of node URLs.
//
// Subscriptions are conventionally the whole line-separated list encoded as a
// single base64 blob, but some providers serve it in the clear, so both are
// accepted.
func Decode(raw []byte) []string {
	text := strings.TrimSpace(string(raw))
	if text == "" {
		return nil
	}
	if decoded, ok := tryBase64(text); ok {
		text = decoded
	}
	var out []string
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		out = append(out, line)
	}
	return out
}

// tryBase64 decodes text if it looks like a base64 blob that yields node URLs.
func tryBase64(text string) (string, bool) {
	compact := strings.Map(func(r rune) rune {
		if r == '\n' || r == '\r' || r == ' ' || r == '\t' {
			return -1
		}
		return r
	}, text)
	b, err := decodeBase64(compact)
	if err != nil {
		return "", false
	}
	s := string(b)
	// Only treat it as base64 if the result actually contains node URLs;
	// otherwise a plaintext list that happens to be valid base64 would be
	// mangled.
	if !strings.Contains(s, "://") {
		return "", false
	}
	return s, true
}

// decodeBase64 accepts standard and URL-safe alphabets, padded or not.
func decodeBase64(s string) ([]byte, error) {
	encodings := []*base64.Encoding{
		base64.StdEncoding, base64.RawStdEncoding,
		base64.URLEncoding, base64.RawURLEncoding,
	}
	var lastErr error
	for _, enc := range encodings {
		b, err := enc.DecodeString(s)
		if err == nil {
			return b, nil
		}
		lastErr = err
	}
	return nil, lastErr
}

// Parse converts subscription node URLs into Nodes, skipping and reporting the
// ones it cannot handle. Duplicate connection configurations keep their
// first occurrence.
func Parse(lines []string) ([]Node, []error) {
	var nodes []Node
	var errs []error
	seen := make(map[Node]bool)
	for _, line := range lines {
		node, err := ParseURL(line)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if err := node.Validate(); err != nil {
			errs = append(errs, err)
			continue
		}
		if seen[node.Key()] {
			continue
		}
		seen[node.Key()] = true
		nodes = append(nodes, node)
	}
	return nodes, errs
}

// ParseURL parses a single proxy share link.
func ParseURL(raw string) (Node, error) {
	switch {
	case strings.HasPrefix(raw, "ss://"):
		return parseShadowsocks(raw)
	case strings.HasPrefix(raw, "vless://"):
		return parseVLESS(raw)
	case strings.HasPrefix(raw, "socks5://"):
		return parseSOCKS5(raw)
	case strings.HasPrefix(raw, "vmess://"):
		return parseVMess(raw)
	default:
		scheme := raw
		if i := strings.Index(raw, "://"); i >= 0 {
			scheme = raw[:i]
		} else if len(scheme) > 16 {
			scheme = scheme[:16]
		}
		return Node{}, fmt.Errorf("subscription: unsupported scheme %q", scheme)
	}
}

// parseShadowsocks handles both the legacy form, where the whole
// method:password@host:port is base64 encoded, and SIP002, where only the
// userinfo is.
func parseShadowsocks(raw string) (Node, error) {
	body := strings.TrimPrefix(raw, "ss://")
	name := ""
	if i := strings.Index(body, "#"); i >= 0 {
		name = decodeFragment(body[i+1:])
		body = body[:i]
	}
	// Share links can carry extra parameters and an optional trailing slash.
	if i := strings.Index(body, "?"); i >= 0 {
		query, err := url.ParseQuery(body[i+1:])
		if err != nil || query.Get("plugin") != "" {
			return Node{}, fmt.Errorf("subscription: ss: unsupported plugin or query")
		}
		body = body[:i]
	}

	if at := strings.LastIndex(body, "@"); at >= 0 {
		// SIP002: base64(method:password)@host:port
		userInfo, err := url.PathUnescape(body[:at])
		if err != nil {
			return Node{}, fmt.Errorf("subscription: ss: invalid userinfo escape")
		}
		hostPort := strings.TrimSuffix(body[at+1:], "/")
		decoded, err := decodeBase64(userInfo)
		if err != nil {
			// Some generators leave the userinfo percent-encoded rather than
			// base64 encoded.
			decoded = []byte(userInfo)
		}
		method, password, ok := strings.Cut(string(decoded), ":")
		if !ok {
			return Node{}, fmt.Errorf("subscription: ss: userinfo must be method:password")
		}
		host, port, err := splitHostPort(hostPort)
		if err != nil {
			return Node{}, fmt.Errorf("subscription: ss: %w", err)
		}
		return Node{Name: name, Type: TypeShadowsocks, Host: host, Port: port, Method: method, Password: password}, nil
	}

	// Legacy: base64(method:password@host:port)
	decoded, err := decodeBase64(body)
	if err != nil {
		return Node{}, fmt.Errorf("subscription: ss: decode body: %w", err)
	}
	inner := string(decoded)
	at := strings.LastIndex(inner, "@")
	if at < 0 {
		return Node{}, fmt.Errorf("subscription: ss: legacy body must be method:password@host:port")
	}
	method, password, ok := strings.Cut(inner[:at], ":")
	if !ok {
		return Node{}, fmt.Errorf("subscription: ss: legacy body must be method:password@host:port")
	}
	host, port, err := splitHostPort(inner[at+1:])
	if err != nil {
		return Node{}, fmt.Errorf("subscription: ss: %w", err)
	}
	return Node{Name: name, Type: TypeShadowsocks, Host: host, Port: port, Method: method, Password: password}, nil
}

func parseVLESS(raw string) (Node, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return Node{}, fmt.Errorf("subscription: vless: invalid URI")
	}
	if u.User == nil || u.User.Username() == "" {
		return Node{}, fmt.Errorf("subscription: vless: missing uuid")
	}
	host, port, err := splitHostPort(u.Host)
	if err != nil {
		return Node{}, fmt.Errorf("subscription: vless: %w", err)
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return Node{}, fmt.Errorf("subscription: vless: invalid query")
	}
	n := Node{
		Name:        u.Fragment,
		Type:        TypeVLESS,
		Host:        host,
		Port:        port,
		UUID:        u.User.Username(),
		Flow:        q.Get("flow"),
		Security:    q.Get("security"),
		SNI:         q.Get("sni"),
		Fingerprint: q.Get("fp"),
		PublicKey:   q.Get("pbk"),
		ShortID:     q.Get("sid"),
		Transport:   q.Get("type"),
	}
	if n.Security == "none" {
		n.Security = ""
	}
	if n.Transport == "" {
		n.Transport = "tcp"
	}
	if enc := q.Get("encryption"); enc != "" && enc != "none" {
		return Node{}, fmt.Errorf("subscription: vless: unsupported encryption %q", enc)
	}
	return n, nil
}

func splitHostPort(s string) (string, uint16, error) {
	host, portStr, err := net.SplitHostPort(s)
	if err != nil {
		return "", 0, fmt.Errorf("invalid host:port")
	}
	port, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil || port == 0 {
		return "", 0, fmt.Errorf("invalid port")
	}
	if host == "" || strings.ContainsAny(host, " /\t\r\n@?#\x00") {
		return "", 0, fmt.Errorf("invalid host")
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.Unmap().String(), uint16(port), nil
	}
	return strings.ToLower(host), uint16(port), nil
}

// decodeFragment percent-decodes a node name, falling back to the raw text.
func decodeFragment(s string) string {
	if unescaped, err := url.PathUnescape(s); err == nil {
		return unescaped
	}
	return s
}
