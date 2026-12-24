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

	"proxy-selector/internal/frpinput"
	"proxy-selector/internal/geodata"
	"proxy-selector/internal/speedtest"
	"proxy-selector/internal/subscription"
)

type Config struct {
	DataDir         string
	Log             LogConfig
	Control         ControlConfig
	TrafficStats    TrafficStatsConfig
	InputGroups     []InputGroup
	Outputs         []Output
	Geodata         geodata.Config
	GeoRequirements geodata.Requirements
	GeoOutputIndex  *int
	ProbeServer     *speedtest.ServerConfig
}

type configFile struct {
	Data         yaml.Node           `yaml:"data"`
	Log          *logFile            `yaml:"log"`
	Control      *controlFile        `yaml:"control"`
	TrafficStats *trafficStatsFile   `yaml:"traffic_stats"`
	SOCKS5       *legacySOCKS5       `yaml:"socks5"`
	Inputs       []*inputFile        `yaml:"inputs"`
	Subscription subscription.Config `yaml:"subscription"`
	Outputs      []*outputFile       `yaml:"outputs"`
	InputGroups  []*inputGroupFile   `yaml:"input_groups"`
	Geodata      geodataFile         `yaml:"geodata"`
	GeoRefresh   time.Duration       `yaml:"geodata_refresh"`
	ProbeServer  *probeServerFile    `yaml:"probe_server"`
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
	if config.DataDir != "" && !filepath.IsAbs(config.DataDir) {
		config.DataDir, err = filepath.Abs(filepath.Join(filepath.Dir(path), config.DataDir))
		if err != nil {
			return Config{}, fmt.Errorf("resolve data directory: %w", err)
		}
	}
	if config.Control.Socket != "" && !filepath.IsAbs(config.Control.Socket) {
		config.Control.Socket, err = filepath.Abs(filepath.Join(filepath.Dir(path), config.Control.Socket))
		if err != nil {
			return Config{}, fmt.Errorf("resolve control socket: %w", err)
		}
	}
	if config.TrafficStats.Database != "" && !filepath.IsAbs(config.TrafficStats.Database) {
		config.TrafficStats.Database, err = filepath.Abs(filepath.Join(filepath.Dir(path), config.TrafficStats.Database))
		if err != nil {
			return Config{}, fmt.Errorf("resolve traffic_stats database: %w", err)
		}
	}
	baseDir := filepath.Dir(path)
	for gi := range config.InputGroups {
		for ii := range config.InputGroups[gi].Inputs {
			entry := &config.InputGroups[gi].Inputs[ii]
			provider, ok := entry.Options.(frpinput.ConfigProvider)
			if !ok {
				continue
			}
			frpCfg, _ := provider.FRPConfig()
			resolved, err := frpCfg.ResolvePaths(baseDir)
			if err != nil {
				return Config{}, fmt.Errorf("input_groups[%d].inputs[%d]: %w", gi, ii, err)
			}
			entry.Options = provider.WithFRPConfig(resolved)
		}
	}
	return config, nil
}

func Parse(body []byte) (Config, error) {
	var header struct {
		Log          yaml.Node `yaml:"log"`
		Control      yaml.Node `yaml:"control"`
		TrafficStats yaml.Node `yaml:"traffic_stats"`
		SOCKS5       yaml.Node `yaml:"socks5"`
		Inputs       yaml.Node `yaml:"inputs"`
		Subscription yaml.Node `yaml:"subscription"`
		Outputs      yaml.Node `yaml:"outputs"`
		Selection    yaml.Node `yaml:"selection"`
		InputGroups  yaml.Node `yaml:"input_groups"`
		ProbeServer  yaml.Node `yaml:"probe_server"`
	}
	if err := yaml.Unmarshal(body, &header); err != nil {
		return Config{}, err
	}
	if header.Log.Kind != 0 && header.Log.Kind != yaml.MappingNode && header.Log.ShortTag() != "!!null" {
		return Config{}, errors.New("log must be a mapping")
	}
	if header.Control.Kind != 0 && header.Control.Kind != yaml.MappingNode && header.Control.ShortTag() != "!!null" {
		return Config{}, errors.New("control must be a mapping")
	}
	if header.TrafficStats.Kind != 0 && header.TrafficStats.Kind != yaml.MappingNode && header.TrafficStats.ShortTag() != "!!null" {
		return Config{}, errors.New("traffic_stats must be a mapping")
	}
	if header.Selection.Kind != 0 {
		return Config{}, errors.New("top-level selection has moved to outputs[].selection")
	}
	if header.ProbeServer.Kind != 0 && header.ProbeServer.Kind != yaml.MappingNode {
		return Config{}, errors.New("probe_server must be a mapping")
	}
	hasProbeServer := header.ProbeServer.Kind != 0
	hasProxy := header.InputGroups.Kind != 0 ||
		header.Outputs.Kind != 0 ||
		header.Inputs.Kind != 0 ||
		header.SOCKS5.Kind != 0 ||
		header.Subscription.Kind != 0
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
	if wire.Data.Kind != 0 || hasProxy || !hasProbeServer {
		if wire.Data.ShortTag() != "!!str" || wire.Data.Decode(&dataDir) != nil || strings.TrimSpace(dataDir) == "" {
			return Config{}, errors.New("data must specify a non-empty directory path")
		}
	}
	cleanDataDir := ""
	if dataDir != "" {
		cleanDataDir = filepath.Clean(dataDir)
	}
	logCfg, err := wire.Log.parse()
	if err != nil {
		return Config{}, err
	}
	controlCfg, err := wire.Control.parse(cleanDataDir)
	if err != nil {
		return Config{}, err
	}
	trafficCfg, err := wire.TrafficStats.parse(cleanDataDir)
	if err != nil {
		return Config{}, err
	}
	var probeServer *speedtest.ServerConfig
	if wire.ProbeServer != nil {
		if err := wire.ProbeServer.config.Validate(); err != nil {
			return Config{}, fmt.Errorf("probe_server: %w", err)
		}
		cfgCopy := wire.ProbeServer.config
		probeServer = &cfgCopy
	}
	geo, err := wire.Geodata.parse(wire.GeoRefresh)
	if err != nil {
		return Config{}, err
	}
	if !hasProxy && hasProbeServer {
		if _, err := wire.Geodata.resolveOutput(nil, nil); err != nil {
			return Config{}, err
		}
		return Config{DataDir: cleanDataDir, Log: logCfg, Control: controlCfg, TrafficStats: trafficCfg, Geodata: geo, ProbeServer: probeServer}, nil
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
	cfg := Config{DataDir: cleanDataDir, Log: logCfg, Control: controlCfg, TrafficStats: trafficCfg, Outputs: outputs, Geodata: geo, GeoOutputIndex: geoOutput, ProbeServer: probeServer}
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
	if err := validateFRPInputConflicts(cfg.InputGroups); err != nil {
		return Config{}, err
	}
	if err := cfg.Geodata.Validate(cfg.GeoRequirements); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func validateFRPInputConflicts(groups []InputGroup) error {
	type portKey struct {
		server     string
		remotePort int
	}
	type nameKey struct {
		server    string
		proxyName string
	}
	seenPorts := make(map[portKey]string)
	seenNames := make(map[nameKey]string)
	for gi, group := range groups {
		for ii, entry := range group.Inputs {
			provider, ok := entry.Options.(frpinput.ConfigProvider)
			if !ok {
				continue
			}
			frpCfg, prefix := provider.FRPConfig()
			server, err := frpCfg.NormalizedServer()
			if err != nil {
				return fmt.Errorf("input_groups[%d].inputs[%d]: %w", gi, ii, err)
			}
			loc := fmt.Sprintf("input_groups[%d].inputs[%d]", gi, ii)
			pk := portKey{server: server, remotePort: frpCfg.RemotePort}
			if prev, dup := seenPorts[pk]; dup {
				return fmt.Errorf("%s: duplicate frp remote_port %d on server %s (already used by %s)", loc, frpCfg.RemotePort, server, prev)
			}
			seenPorts[pk] = loc

			fullName := frpCfg.FullProxyName(prefix)
			nk := nameKey{server: server, proxyName: fullName}
			if prev, dup := seenNames[nk]; dup {
				return fmt.Errorf("%s: duplicate frp proxy_name %q on server %s (already used by %s)", loc, fullName, server, prev)
			}
			seenNames[nk] = loc
		}
	}
	return nil
}
