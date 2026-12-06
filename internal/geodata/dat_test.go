package geodata

import (
	"net/netip"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
)

func TestGeoSiteDATMatchesDomainTypesAndAttributes(t *testing.T) {
	data := namedSet("EXAMPLE",
		siteRecord(0, "-asset", "CN"),
		siteRecord(1, `^api[0-9]+\.test$`, "CN", "Ads"),
		siteRecord(2, "example.com", "cn", "ads"),
		siteRecord(3, "exact.test"),
	)
	sites, err := compileSites(data, []string{"example", "example@cn@ads", "example@unknown"})
	if err != nil {
		t.Fatal(err)
	}
	snapshot := &Snapshot{sites: sites}
	for _, tt := range []struct {
		group   string
		host    string
		inverse bool
		want    bool
	}{
		{"example", "my-asset.test", false, true},
		{"example", "api23.test", false, true},
		{"example", "example.com", false, true},
		{"example", "sub.example.com", false, true},
		{"example", "notexample.com", false, false},
		{"example", "exact.test", false, true},
		{"example", "sub.exact.test", false, false},
		{"example@cn@ads", "sub.example.com", false, true},
		{"example@cn@ads", "api23.test", false, true},
		{"example@cn@ads", "my-asset.test", false, false},
		{"example@unknown", "example.com", false, false},
		{"example", "outside.test", true, true},
		{"example", "exact.test", true, false},
		{"example", "", true, false},
		{"missing", "example.com", true, false},
	} {
		if got := snapshot.MatchSite(tt.group, tt.host, tt.inverse); got != tt.want {
			t.Errorf("group %q host %q inverse %v = %v, want %v", tt.group, tt.host, tt.inverse, got, tt.want)
		}
	}
}

func TestGeoIPDATMatchesIPv4IPv6AndInverse(t *testing.T) {
	data := namedSet("CN",
		cidrRecord(netip.MustParsePrefix("192.0.2.0/24")),
		cidrRecord(netip.MustParsePrefix("2001:db8:1::/48")),
		cidrRecord(netip.MustParsePrefix("::ffff:198.51.100.0/120")),
	)
	data = append(data, namedSet("LAN", cidrRecord(netip.MustParsePrefix("192.0.2.0/24")))...)
	sets, err := compileIPSets(data, []string{"cn", "!cn", "!lan"})
	if err != nil {
		t.Fatal(err)
	}
	snapshot := &Snapshot{ipSets: sets}
	for _, address := range []string{"192.0.2.5", "2001:db8:1::1", "198.51.100.8"} {
		ip := netip.MustParseAddr(address)
		if !snapshot.MatchGeoIP([]string{"cn"}, ip) || snapshot.MatchGeoIP([]string{"!cn"}, ip) {
			t.Errorf("%s was not inside the CN set", address)
		}
	}
	for _, address := range []string{"203.0.113.1", "2001:db8:2::1"} {
		ip := netip.MustParseAddr(address)
		if snapshot.MatchGeoIP([]string{"cn"}, ip) || !snapshot.MatchGeoIP([]string{"!cn"}, ip) {
			t.Errorf("%s was not outside the CN set", address)
		}
	}
	if snapshot.MatchGeoIP([]string{"!cn"}, netip.Addr{}) {
		t.Fatal("inverse GeoIP rule matched an unresolved address")
	}
	if snapshot.MatchGeoIP([]string{"lan"}, netip.MustParseAddr("192.0.2.5")) ||
		!snapshot.MatchGeoIP([]string{"lan"}, netip.MustParseAddr("127.0.0.1")) {
		t.Fatal("DAT set overrode built-in LAN matching")
	}
	if !snapshot.MatchGeoIP([]string{"!lan"}, netip.MustParseAddr("192.0.2.5")) ||
		snapshot.MatchGeoIP([]string{"!lan"}, netip.MustParseAddr("127.0.0.1")) {
		t.Fatal("DAT set overrode built-in !lan matching")
	}
}

func TestRejectInvalidDAT(t *testing.T) {
	data := namedSet("CN", siteRecord(3, "first.test"))
	if _, err := compileSites(data, []string{"missing"}); err == nil || !strings.Contains(err.Error(), "is missing") {
		t.Fatalf("missing set error = %v", err)
	}
	if _, err := compileSites(data[:len(data)-1], []string{"cn"}); err == nil {
		t.Fatal("truncated DAT was accepted")
	}
	if _, err := compileSites(namedSet("CN", siteRecord(1, "[")), []string{"cn"}); err == nil {
		t.Fatal("invalid GeoSite expression was accepted")
	}
	badCIDR := fieldBytes(nil, 1, []byte{192, 0, 2, 0})
	badCIDR = fieldUint(badCIDR, 2, 33)
	if _, err := compileIPSets(namedSet("CN", badCIDR), []string{"cn"}); err == nil {
		t.Fatal("invalid GeoIP prefix was accepted")
	}
}

func namedSet(name string, records ...[]byte) []byte {
	data := fieldBytes(nil, 1, []byte(name))
	for _, record := range records {
		data = fieldBytes(data, 2, record)
	}
	return fieldBytes(nil, 1, data)
}

func siteRecord(kind uint64, value string, attributes ...string) []byte {
	record := fieldBytes(nil, 2, []byte(value))
	if kind != 0 {
		record = fieldUint(record, 1, kind)
	}
	for _, name := range attributes {
		record = fieldBytes(record, 3, fieldBytes(nil, 1, []byte(name)))
	}
	return record
}

func cidrRecord(prefix netip.Prefix) []byte {
	return fieldUint(fieldBytes(nil, 1, prefix.Addr().AsSlice()), 2, uint64(prefix.Bits()))
}

func fieldBytes(data []byte, field protowire.Number, value []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(data, field, protowire.BytesType), value)
}

func fieldUint(data []byte, field protowire.Number, value uint64) []byte {
	return protowire.AppendVarint(protowire.AppendTag(data, field, protowire.VarintType), value)
}
