// Package geodata loads the databases used by GeoIP, GeoSite and ASN rules.
package geodata

import (
	"errors"
	"fmt"
	"time"

	"proxy-selector/internal/cache"
)

const DefaultRefresh = 24 * time.Hour

type Config struct {
	GeoSite string
	GeoIP   string
	ASN     string
	Refresh time.Duration
}

// Requirements lists the datasets and groups referenced by the routers.
type Requirements struct {
	SiteGroups []string
	IPCodes    []string
	ASN        bool
}

func (r *Requirements) Add(other Requirements) {
	r.SiteGroups = append(r.SiteGroups, other.SiteGroups...)
	r.IPCodes = append(r.IPCodes, other.IPCodes...)
	r.ASN = r.ASN || other.ASN
}

func (c Config) Validate(r Requirements) error {
	if c.Refresh < 0 {
		return errors.New("geodata_refresh must be nonnegative")
	}
	for _, source := range []struct{ name, link string }{{"geosite", c.GeoSite}, {"geoip", c.GeoIP}, {"asn", c.ASN}} {
		if source.link != "" {
			if err := cache.ValidateURL(source.link); err != nil {
				return fmt.Errorf("geodata.%s: %w", source.name, err)
			}
		}
	}
	if len(r.SiteGroups) != 0 && c.GeoSite == "" {
		return errors.New("geosite routers require geodata.geosite")
	}
	if len(r.IPCodes) != 0 && c.GeoIP == "" {
		return errors.New("geoip routers require geodata.geoip")
	}
	if r.ASN && c.ASN == "" {
		return errors.New("ip_asn routers require geodata.asn")
	}
	return nil
}
