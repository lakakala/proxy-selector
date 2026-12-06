package geodata

import (
	"bytes"
	"fmt"
	"net/netip"
	"strconv"
	"strings"

	"github.com/oschwald/maxminddb-golang"
)

type countryDB struct {
	reader *maxminddb.Reader
}

type countryRecord struct {
	Country struct {
		Code string `maxminddb:"iso_code"`
	} `maxminddb:"country"`
}

func readCountryDB(data []byte) (*countryDB, error) {
	reader, err := verifiedMMDB(data)
	if err != nil {
		return nil, err
	}
	switch name := reader.Metadata.DatabaseType; name {
	case "sing-geoip", "Meta-geoip0":
	default:
		lower := strings.ToLower(name)
		if !strings.Contains(lower, "country") && !strings.Contains(lower, "city") {
			return nil, fmt.Errorf("unsupported GeoIP MMDB type %q", name)
		}
	}
	return &countryDB{reader: reader}, nil
}

func (d *countryDB) lookup(ip netip.Addr) []string {
	switch d.reader.Metadata.DatabaseType {
	case "sing-geoip":
		var code string
		if d.reader.Lookup(ip.AsSlice(), &code) == nil && code != "" {
			return []string{strings.ToLower(code)}
		}
	case "Meta-geoip0":
		var record any
		if d.reader.Lookup(ip.AsSlice(), &record) != nil {
			return nil
		}
		switch value := record.(type) {
		case string:
			if value != "" {
				return []string{strings.ToLower(value)}
			}
		case []any:
			codes := make([]string, 0, len(value))
			for _, item := range value {
				if code, ok := item.(string); ok && code != "" {
					codes = append(codes, strings.ToLower(code))
				}
			}
			return codes
		}
	default:
		var record countryRecord
		if d.reader.Lookup(ip.AsSlice(), &record) == nil && record.Country.Code != "" {
			return []string{strings.ToLower(record.Country.Code)}
		}
	}
	return nil
}

type asnDB struct {
	reader *maxminddb.Reader
}

const ipInfoASNType = "ipinfo generic_asn_free.mmdb"

func readASNDB(data []byte) (*asnDB, error) {
	reader, err := verifiedMMDB(data)
	if err != nil {
		return nil, err
	}
	switch reader.Metadata.DatabaseType {
	case "GeoLite2-ASN", "DBIP-ASN-Lite (compat=GeoLite2-ASN)", ipInfoASNType:
		return &asnDB{reader: reader}, nil
	default:
		return nil, fmt.Errorf("unsupported ASN MMDB type %q", reader.Metadata.DatabaseType)
	}
}

func (d *asnDB) lookup(ip netip.Addr) uint32 {
	if d.reader.Metadata.DatabaseType == ipInfoASNType {
		var record struct {
			ASN string `maxminddb:"asn"`
		}
		if d.reader.Lookup(ip.AsSlice(), &record) != nil {
			return 0
		}
		value, ok := strings.CutPrefix(record.ASN, "AS")
		if !ok {
			return 0
		}
		asn, err := strconv.ParseUint(value, 10, 32)
		if err != nil {
			return 0
		}
		return uint32(asn)
	}
	var record struct {
		ASN uint32 `maxminddb:"autonomous_system_number"`
	}
	if d.reader.Lookup(ip.AsSlice(), &record) != nil {
		return 0
	}
	return record.ASN
}

func verifiedMMDB(data []byte) (reader *maxminddb.Reader, err error) {
	defer func() {
		if failure := recover(); failure != nil {
			// Invalid file dimensions can cause the reader to panic while opening.
			reader = nil
			err = fmt.Errorf("invalid MMDB: %v", failure)
		}
	}()
	reader, err = maxminddb.FromBytes(data)
	if err != nil {
		return nil, err
	}
	metadata := reader.Metadata
	if metadata.BinaryFormatMajorVersion != 2 || metadata.IPVersion != 4 && metadata.IPVersion != 6 {
		return nil, fmt.Errorf("unsupported MMDB version %d or IP version %d", metadata.BinaryFormatMajorVersion, metadata.IPVersion)
	}
	var separator [16]byte
	bytesPerNode := metadata.RecordSize / 4
	if metadata.NodeCount == 0 || metadata.NodeCount > uint(len(data)-len(separator))/bytesPerNode {
		return nil, fmt.Errorf("invalid MMDB tree size")
	}
	treeEnd := metadata.NodeCount * bytesPerNode
	if !bytes.Equal(data[treeEnd:treeEnd+uint(len(separator))], separator[:]) {
		return nil, fmt.Errorf("invalid MMDB data separator")
	}
	// Mihomo's Meta database can point to values inside another record.
	// Decode each referenced value to validate those pointers as well.
	networks := reader.Networks(maxminddb.SkipAliasedNetworks)
	for networks.Next() {
		var record any
		if _, err := networks.Network(&record); err != nil {
			return nil, err
		}
	}
	if err := networks.Err(); err != nil {
		return nil, err
	}
	return reader, nil
}
