// Package config loads the YAML schemas for the strategy and proxy entries.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"proxy-selector/internal/geodata"
	"proxy-selector/internal/subscription"
)

type Config struct {
	DataDir         string
	InputGroups     []InputGroup
	Outputs         []Output
	Geodata         geodata.Config
	GeoRequirements geodata.Requirements
	GeoOutputIndex  *int
}

type configFile struct {
	Data         yaml.Node           `yaml:"data"`
	SOCKS5       *legacySOCKS5       `yaml:"socks5"`
	Inputs       []*inputFile        `yaml:"inputs"`
	Subscription subscription.Config `yaml:"subscription"`
	Outputs      []*outputFile       `yaml:"outputs"`
	InputGroups  []*inputGroupFile   `yaml:"input_groups"`
	Geodata      geodataFile         `yaml:"geodata"`
	GeoRefresh   time.Duration       `yaml:"geodata_refresh"`
}

func Load(path string) (Config, error) {
	body, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	config, err := Parse(body)
	if err != nil {
		return Config{}, fmt.Errorf("config %s: %w", path, err)
	}
	if !filepath.IsAbs(config.DataDir) {
		config.DataDir, err = filepath.Abs(filepath.Join(filepath.Dir(path), config.DataDir))
		if err != nil {
			return Config{}, fmt.Errorf("resolve data directory: %w", err)
		}
	}
	return config, nil
}

func Parse(body []byte) (Config, error) {
	var header struct {
		SOCKS5       yaml.Node `yaml:"socks5"`
		Inputs       yaml.Node `yaml:"inputs"`
		Subscription yaml.Node `yaml:"subscription"`
		Outputs      yaml.Node `yaml:"outputs"`
		Selection    yaml.Node `yaml:"selection"`
		InputGroups  yaml.Node `yaml:"input_groups"`
	}
	if err := yaml.Unmarshal(body, &header); err != nil {
		return Config{}, err
	}
	if header.Selection.Kind != 0 {
		return Config{}, errors.New("top-level selection has moved to outputs[].selection")
	}
	grouped := header.InputGroups.Kind != 0
	if grouped {
		if header.Inputs.Kind != 0 || header.SOCKS5.Kind != 0 {
			return Config{}, errors.New("input_groups cannot be combined with top-level inputs or socks5")
		}
		if header.Outputs.Kind == 0 {
			return Config{}, errors.New("input_groups requires keyed outputs")
		}
	}
	if header.Outputs.Kind != 0 {
		if header.Subscription.Kind != 0 {
			return Config{}, errors.New("outputs and top-level subscription cannot both be configured")
		}
		if header.Outputs.ShortTag() == "!!null" {
			return Config{}, errors.New("outputs must be a non-empty list")
		}
	}
	if header.Inputs.Kind != 0 {
		if header.SOCKS5.Kind != 0 {
			return Config{}, errors.New("inputs and top-level socks5 cannot both be configured")
		}
		if header.Inputs.ShortTag() == "!!null" {
			return Config{}, errors.New("inputs must be a non-empty list")
		}
	}

	wire := configFile{Subscription: subscription.DefaultConfig(), GeoRefresh: geodata.DefaultRefresh}
	decoder := yaml.NewDecoder(bytes.NewReader(body))
	decoder.KnownFields(true)
	if err := decoder.Decode(&wire); err != nil {
		return Config{}, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return Config{}, errors.New("configuration must contain a single YAML document")
	}
	var dataDir string
	if wire.Data.ShortTag() != "!!str" || wire.Data.Decode(&dataDir) != nil || strings.TrimSpace(dataDir) == "" {
		return Config{}, errors.New("data must specify a non-empty directory path")
	}
	geo, err := wire.Geodata.parse(wire.GeoRefresh)
	if err != nil {
		return Config{}, err
	}
	outputs, err := parseOutputs(wire.Outputs, wire.Subscription)
	if err != nil {
		return Config{}, err
	}
	outputIndex, err := indexOutputs(outputs, grouped)
	if err != nil {
		return Config{}, err
	}
	if err := resolveOutputReferences(wire.Outputs, outputs, outputIndex); err != nil {
		return Config{}, err
	}
	geoOutput, err := wire.Geodata.resolveOutput(outputs, outputIndex)
	if err != nil {
		return Config{}, err
	}
	cfg := Config{DataDir: filepath.Clean(dataDir), Outputs: outputs, Geodata: geo, GeoOutputIndex: geoOutput}
	if grouped {
		cfg.InputGroups, err = parseInputGroups(wire.InputGroups, outputIndex, &cfg.GeoRequirements)
		if err != nil {
			return Config{}, err
		}
	} else {
		if len(outputs) > 1 {
			references := make([]int, len(outputs))
			for i := range references {
				if output := outputs[i]; output.Type == OutputDirect || output.Type == OutputBlackhole {
					return Config{}, fmt.Errorf("input_groups is required to route multiple outputs including %s", output.Type)
				}
				references[i] = i
			}
			cfg.Outputs = append(outputs, Output{Type: "virtual", References: references})
		}
		group, err := parseLegacyGroup(wire, len(cfg.Outputs)-1)
		if err != nil {
			return Config{}, err
		}
		cfg.InputGroups = []InputGroup{group}
	}
	if err := cfg.Geodata.Validate(cfg.GeoRequirements); err != nil {
		return Config{}, err
	}
	return cfg, nil
}
