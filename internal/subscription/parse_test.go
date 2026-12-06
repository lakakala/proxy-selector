package subscription

import (
	"encoding/base64"
	"strings"
	"testing"
)

func TestParseShadowsocksLegacy(t *testing.T) {
	// The legacy form base64-encodes method, password, host and port together.
	// Every value here is invented; 192.0.2.0/24 is a documentation range.
	// base64("aes-256-gcm:not-a-real-password@192.0.2.1:13907")
	raw := "ss://YWVzLTI1Ni1nY206bm90LWEtcmVhbC1wYXNzd29yZEAxOTIuMC4yLjE6MTM5MDc=#provider-1@ss1.example.com:13907"
	n, err := ParseURL(raw)
	if err != nil {
		t.Fatalf("ParseURL: %v", err)
	}
	if n.Type != TypeShadowsocks {
		t.Errorf("Type = %q, want %q", n.Type, TypeShadowsocks)
	}
	if n.Host != "192.0.2.1" || n.Port != 13907 {
		t.Errorf("endpoint = %s, want 192.0.2.1:13907", n.Endpoint())
	}
	if n.Method != "aes-256-gcm" {
		t.Errorf("Method = %q, want aes-256-gcm", n.Method)
	}
	if n.Password != "not-a-real-password" {
		t.Errorf("Password = %q", n.Password)
	}
	// The fragment contains an @, which must not be mistaken for the userinfo
	// separator of the URL body.
	if n.Name != "provider-1@ss1.example.com:13907" {
		t.Errorf("Name = %q", n.Name)
	}
}

func TestParseShadowsocksSIP002(t *testing.T) {
	// base64url("aes-256-gcm:secret") = YWVzLTI1Ni1nY206c2VjcmV0
	n, err := ParseURL("ss://YWVzLTI1Ni1nY206c2VjcmV0@example.com:8388#node")
	if err != nil {
		t.Fatalf("ParseURL: %v", err)
	}
	if n.Method != "aes-256-gcm" || n.Password != "secret" {
		t.Errorf("got method=%q password=%q", n.Method, n.Password)
	}
	if n.Host != "example.com" || n.Port != 8388 {
		t.Errorf("endpoint = %s", n.Endpoint())
	}
}

func TestParseVLESSReality(t *testing.T) {
	// Invented credentials in a provider's real parameter layout. The fragment
	// is URL-encoded, which the parser must decode.
	raw := "vless://00000000-0000-4000-8000-000000000001@192.0.2.10:443?encryption=none&flow=xtls-rprx-vision&security=reality&sni=portal.example.com&fp=chrome&pbk=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA&sid=0123456789abcdef&type=tcp#provider%40vless.example.com%3A443"
	n, err := ParseURL(raw)
	if err != nil {
		t.Fatalf("ParseURL: %v", err)
	}
	if n.UUID != "00000000-0000-4000-8000-000000000001" {
		t.Errorf("UUID = %q", n.UUID)
	}
	if n.Flow != "xtls-rprx-vision" || n.Security != "reality" {
		t.Errorf("flow=%q security=%q", n.Flow, n.Security)
	}
	if n.SNI != "portal.example.com" || n.Fingerprint != "chrome" {
		t.Errorf("sni=%q fp=%q", n.SNI, n.Fingerprint)
	}
	if n.PublicKey != "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA" || n.ShortID != "0123456789abcdef" {
		t.Errorf("pbk=%q sid=%q", n.PublicKey, n.ShortID)
	}
	if n.Transport != "tcp" {
		t.Errorf("Transport = %q", n.Transport)
	}
	if n.Name != "provider@vless.example.com:443" {
		t.Errorf("Name = %q", n.Name)
	}
	if err := n.Validate(); err != nil {
		t.Errorf("Validate: %v", err)
	}
}

func TestParseRejectsUnsupported(t *testing.T) {
	for _, raw := range []string{
		"trojan://pass@example.com:443",
		"vmess://eyJhZGQiOiJ4In0=",
		"ss://not-base64-at-all",
		"vless://@example.com:443",
	} {
		if _, err := ParseURL(raw); err == nil {
			t.Errorf("ParseURL(%q) succeeded, want error", raw)
		}
	}
}

func TestParseDeduplicatesByConnectionConfiguration(t *testing.T) {
	lines := []string{
		"ss://YWVzLTI1Ni1nY206c2VjcmV0@example.com:8388#a",
		"ss://YWVzLTI1Ni1nY206c2VjcmV0@EXAMPLE.COM:8388/#b",
		"ss://aes-256-gcm:a%2Bb@example.com:8388#different",
		"trojan://nope@example.com:443",
	}
	nodes, errs := Parse(lines)
	if len(nodes) != 2 {
		t.Fatalf("got %d nodes, want 2", len(nodes))
	}
	if nodes[0].Name != "a" {
		t.Errorf("kept %q, want the first occurrence", nodes[0].Name)
	}
	if len(errs) != 1 {
		t.Errorf("got %d errors, want 1 (the trojan line)", len(errs))
	}
	if nodes[1].Password != "a+b" {
		t.Error("different credentials should be preserved and percent decoded")
	}
}

// TestDecodeRealSubscription exercises the shape a real provider serves: the
// whole node list as a single base64 blob, mixing SIP002 Shadowsocks with
// VLESS over REALITY. Every credential below is invented -- documentation
// addresses, a made-up UUID and key -- so the fixture can live in the
// repository while keeping the exact format.
func TestDecodeRealSubscription(t *testing.T) {
	plain := strings.Join([]string{
		"ss://" + base64.StdEncoding.EncodeToString([]byte("aes-256-gcm:not-a-real-password-1")) + "@ss1.example.com:13907#ss-1",
		"ss://" + base64.StdEncoding.EncodeToString([]byte("aes-256-gcm:not-a-real-password-2")) + "@ss2.example.com:13907#ss-2",
		fakeReality("192.0.2.10", "reality-1"),
		fakeReality("192.0.2.11", "reality-2"),
		fakeReality("198.51.100.20", "reality-3"),
		fakeReality("198.51.100.21", "reality-4"),
	}, "\n")
	raw := []byte(base64.StdEncoding.EncodeToString([]byte(plain)))

	lines := Decode(raw)
	if len(lines) != 6 {
		t.Fatalf("Decode returned %d lines, want 6", len(lines))
	}
	nodes, errs := Parse(lines)
	for _, e := range errs {
		t.Errorf("unexpected parse error: %v", e)
	}
	if len(nodes) != 6 {
		t.Fatalf("Parse returned %d nodes, want 6", len(nodes))
	}
	var ss, vless int
	for _, n := range nodes {
		switch n.Type {
		case TypeShadowsocks:
			ss++
		case TypeVLESS:
			vless++
			if n.Security != "reality" || n.Flow != "xtls-rprx-vision" {
				t.Errorf("node %s: security=%q flow=%q", n.Label(), n.Security, n.Flow)
			}
		}
		if err := n.Validate(); err != nil {
			t.Errorf("node %s: %v", n.Label(), err)
		}
	}
	if ss != 2 || vless != 4 {
		t.Errorf("got %d shadowsocks and %d vless nodes, want 2 and 4", ss, vless)
	}
}

// fakeReality renders a VLESS+REALITY share link with invented credentials in
// the parameter layout providers actually use.
func fakeReality(host, name string) string {
	return "vless://00000000-0000-4000-8000-000000000000@" + host + ":443" +
		"?encryption=none&flow=xtls-rprx-vision&security=reality" +
		"&sni=www.example.com&fp=chrome" +
		"&pbk=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA&sid=0123456789abcdef" +
		"&type=tcp#" + name
}

func TestDecodePlaintextSubscription(t *testing.T) {
	raw := []byte("ss://YWVzLTI1Ni1nY206c2VjcmV0@example.com:8388#a\n\n# comment\nvless://u@h:443?type=tcp\n")
	lines := Decode(raw)
	if len(lines) != 2 {
		t.Fatalf("got %d lines, want 2: %v", len(lines), lines)
	}
}

func TestSOCKS5ShareMatchesStructuredNode(t *testing.T) {
	node, err := ParseURL("socks5://fixture:p%3Aa%2Bss@[2001:db8::1]:1080#socks%20node")
	if err != nil {
		t.Fatal(err)
	}
	direct, err := (SOCKS5Options{
		Server: "[2001:0db8::1]:1080", Username: "fixture", Password: "p:a+ss",
	}).Node()
	if err != nil {
		t.Fatal(err)
	}
	if node.Name != "socks node" || node.Key() != direct.Key() {
		t.Fatal("SOCKS5 link and structured settings did not produce the same node")
	}
}

func TestVMessShareMatchesStructuredNode(t *testing.T) {
	direct, err := (VMessOptions{
		Server: "example.com:443", UUID: "00000000-0000-4000-8000-000000000001",
		TLS: true, Transport: "ws", WSPath: "/wire?q=1", WSHost: "web.example.com",
	}).Node()
	if err != nil {
		t.Fatal(err)
	}
	for _, values := range []string{`"port":"443","aid":0`, `"port":443,"aid":"0"`} {
		data := `{"v":"2","ps":"vmess","add":"EXAMPLE.com","id":"00000000-0000-4000-8000-000000000001",` +
			`"net":"ws","host":"WEB.example.com","path":"/wire?q=1","tls":"tls",` + values + "}"
		link := "vmess://" + base64.RawURLEncoding.EncodeToString([]byte(data))
		node, err := ParseURL(link)
		if err != nil {
			t.Fatal(err)
		}
		if node.Name != "vmess" || node.Key() != direct.Key() {
			t.Fatal("VMess link and structured settings did not produce the same node")
		}
	}
}

func TestDecodeMixedProxySubscription(t *testing.T) {
	vmess := `{"add":"vmess.example.com","port":1080,"id":"00000000-0000-4000-8000-000000000001"}`
	unsupported := `{"add":"vmess.example.com","port":1080,"id":"00000000-0000-4000-8000-000000000001","net":"grpc"}`
	body := strings.Join([]string{
		"ss://aes-256-gcm:test@shadowsocks.example.com:1080",
		fakeReality("192.0.2.4", "vless"),
		"socks5://socks.example.com:1080",
		"vmess://" + base64.StdEncoding.EncodeToString([]byte(vmess)),
		"vmess://" + base64.StdEncoding.EncodeToString([]byte(unsupported)),
	}, "\n")
	for _, raw := range []string{body, base64.StdEncoding.EncodeToString([]byte(body))} {
		nodes, failures := Parse(Decode([]byte(raw)))
		if len(failures) != 1 || len(nodes) != 4 {
			t.Fatalf("decoded %d nodes and %d invalid entries, want 4 and 1", len(nodes), len(failures))
		}
		for i, want := range []string{TypeShadowsocks, TypeVLESS, TypeSOCKS5, TypeVMess} {
			if nodes[i].Type != want {
				t.Fatalf("node %d has type %q, want %q", i, nodes[i].Type, want)
			}
		}
	}
}
