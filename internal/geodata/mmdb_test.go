package geodata

import (
	"bytes"
	"net"
	"net/netip"
	"testing"

	"github.com/maxmind/mmdbwriter"
	"github.com/maxmind/mmdbwriter/mmdbtype"
)

func TestCountryMMDBRecordFormats(t *testing.T) {
	for _, tt := range []struct {
		name   string
		format string
		record mmdbtype.DataType
		codes  []string
	}{
		{"country", "GeoLite2-Country", mmdbtype.Map{"country": mmdbtype.Map{"iso_code": mmdbtype.String("CN")}}, []string{"cn"}},
		{"sing", "sing-geoip", mmdbtype.String("cn"), []string{"cn"}},
		{"meta string", "Meta-geoip0", mmdbtype.String("jp"), []string{"jp"}},
		{"meta labels", "Meta-geoip0", mmdbtype.Slice{mmdbtype.String("cn"), mmdbtype.String("telegram")}, []string{"cn", "telegram"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			db, err := readCountryDB(testMMDB(t, tt.format, map[string]mmdbtype.DataType{"192.0.2.0/24": tt.record}))
			if err != nil {
				t.Fatal(err)
			}
			snapshot := &Snapshot{country: db}
			for _, code := range tt.codes {
				if !snapshot.MatchGeoIP([]string{code}, netip.MustParseAddr("192.0.2.8")) {
					t.Errorf("could not find code %q", code)
				}
			}
			if snapshot.MatchGeoIP(tt.codes, netip.MustParseAddr("198.51.100.8")) {
				t.Fatal("IP without a record matched")
			}
		})
	}
}

func TestMetaMMDBSharedArrayValue(t *testing.T) {
	data := testMMDB(t, "Meta-geoip0", map[string]mmdbtype.DataType{
		"192.0.2.0/24":    mmdbtype.Slice{mmdbtype.String("cn"), mmdbtype.String("telegram"), mmdbtype.String("lan")},
		"198.51.100.0/24": mmdbtype.String("cn"),
	})
	db, err := readCountryDB(data)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := &Snapshot{country: db}
	first := netip.MustParseAddr("192.0.2.8")
	second := netip.MustParseAddr("198.51.100.8")
	if !snapshot.MatchGeoIP([]string{"cn"}, first) || !snapshot.MatchGeoIP([]string{"telegram"}, first) {
		t.Fatal("array record lost its labels")
	}
	if !snapshot.MatchGeoIP([]string{"cn"}, second) || snapshot.MatchGeoIP([]string{"telegram"}, second) {
		t.Fatal("shared value must match only its own label")
	}
	if snapshot.MatchGeoIP([]string{"lan"}, first) {
		t.Fatal("MMDB label overrode built-in LAN matching")
	}
	if !snapshot.MatchGeoIP([]string{"!lan"}, first) || snapshot.MatchGeoIP([]string{"!lan"}, netip.MustParseAddr("127.0.0.1")) {
		t.Fatal("MMDB label overrode built-in !lan matching")
	}

	meta := db.reader.Metadata
	data[meta.NodeCount*meta.RecordSize/4] = 1 // Corrupt the separator after the search tree.
	if _, err := readCountryDB(data); err == nil {
		t.Fatal("MMDB with an invalid separator was accepted")
	}
}

func TestASNMMDBRecordFormats(t *testing.T) {
	standard := mmdbtype.Map{"autonomous_system_number": mmdbtype.Uint32(13335)}
	for _, tt := range []struct {
		format string
		record mmdbtype.DataType
	}{
		{"GeoLite2-ASN", standard},
		{"DBIP-ASN-Lite (compat=GeoLite2-ASN)", standard},
		{ipInfoASNType, mmdbtype.Map{"asn": mmdbtype.String("AS13335")}},
	} {
		t.Run(tt.format, func(t *testing.T) {
			data := testMMDB(t, tt.format, map[string]mmdbtype.DataType{"192.0.2.0/24": tt.record})
			db, err := readASNDB(data)
			if err != nil {
				t.Fatal(err)
			}
			snapshot := &Snapshot{asn: db}
			if got := snapshot.ASN(netip.MustParseAddr("192.0.2.8")); got != 13335 {
				t.Errorf("ASN = %d, want 13335", got)
			}
			if got := snapshot.ASN(netip.MustParseAddr("198.51.100.8")); got != 0 {
				t.Errorf("ASN with no record = %d, want 0", got)
			}
			if _, err := readCountryDB(data); err == nil {
				t.Fatal("ASN database was accepted as a country database")
			}
		})
	}
}

func testMMDB(t *testing.T, format string, records map[string]mmdbtype.DataType) []byte {
	t.Helper()
	options := mmdbwriter.Options{
		DatabaseType:            format,
		Description:             map[string]string{"en": "Geo routing test database"},
		IPVersion:               6,
		IncludeReservedNetworks: true,
	}
	if format == "Meta-geoip0" {
		options.Description = nil
	}
	tree, err := mmdbwriter.New(options)
	if err != nil {
		t.Fatal(err)
	}
	for cidr, record := range records {
		_, network, err := net.ParseCIDR(cidr)
		if err != nil {
			t.Fatal(err)
		}
		if err := tree.Insert(network, record); err != nil {
			t.Fatal(err)
		}
	}
	var data bytes.Buffer
	if _, err := tree.WriteTo(&data); err != nil {
		t.Fatal(err)
	}
	return data.Bytes()
}
