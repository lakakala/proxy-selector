package config

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"proxy-selector/internal/geodata"
)

type geodataFile struct {
	GeoSite   yaml.Node `yaml:"geosite"`
	GeoIP     yaml.Node `yaml:"geoip"`
	ASN       yaml.Node `yaml:"asn"`
	OutputKey yaml.Node `yaml:"output_key"`
}

func (file geodataFile) parse(refresh time.Duration) (geodata.Config, error) {
	cfg := geodata.Config{Refresh: refresh}
	for _, entry := range []struct {
		name string
		node yaml.Node
		link *string
	}{{"geosite", file.GeoSite, &cfg.GeoSite}, {"geoip", file.GeoIP, &cfg.GeoIP}, {"asn", file.ASN, &cfg.ASN}} {
		if entry.node.Kind == 0 {
			continue
		}
		if entry.node.ShortTag() != "!!str" || entry.node.Decode(entry.link) != nil || *entry.link == "" {
			return geodata.Config{}, fmt.Errorf("geodata.%s must be an HTTP(S) URL", entry.name)
		}
	}
	return cfg, nil
}

func (file geodataFile) resolveOutput(outputs []Output, outputIndex map[string]int) (*int, error) {
	if file.OutputKey.Kind == 0 {
		return nil, nil
	}
	var key string
	if file.OutputKey.ShortTag() != "!!str" || file.OutputKey.Decode(&key) != nil || strings.TrimSpace(key) == "" {
		return nil, errors.New("geodata.output_key must specify one non-empty output key")
	}
	index, exists := outputIndex[key]
	if !exists {
		return nil, fmt.Errorf("geodata.output_key references unknown output %q", key)
	}
	if outputs[index].Type == OutputBlackhole {
		return nil, fmt.Errorf("geodata.output_key references blackhole output %q", key)
	}
	return &index, nil
}
