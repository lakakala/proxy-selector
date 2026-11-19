// Package config loads the YAML schema for the selected strategy.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"gopkg.in/yaml.v3"

	"proxy-selector/internal/socks5"
	"proxy-selector/internal/strategy"
	"proxy-selector/internal/subscription"
)

const defaultStrategy = "sticky"

type Config struct {
	Subscription subscription.Config
	SOCKS5       socks5.Config
	StrategyName string
	Strategy     strategy.Strategy
}

type selection[Options any] struct {
	Strategy string  `yaml:"strategy"`
	Options  Options `yaml:"options"`
}

type configFile[Options any] struct {
	Subscription subscription.Config `yaml:"subscription"`
	SOCKS5       socks5.Config       `yaml:"socks5"`
	Selection    selection[Options]  `yaml:"selection"`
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
	return config, nil
}

func Parse(body []byte) (Config, error) {
	header := configFile[any]{}
	header.Selection.Strategy = defaultStrategy
	if err := yaml.Unmarshal(body, &header); err != nil {
		return Config{}, err
	}
	probe := strategy.DefaultProbeOptions()
	switch header.Selection.Strategy {
	case "sticky":
		return decode(body, defaultStrategy, strategy.StickyOptions{Probe: probe, TTL: 5 * time.Minute}, strategy.NewSticky)
	case "lowest_latency":
		return decode(body, "lowest_latency", strategy.LowestLatencyOptions{Probe: probe}, strategy.NewLowestLatency)
	case "round_robin":
		return decode(body, "round_robin", strategy.RoundRobinOptions{Probe: probe, BatchSize: 1}, strategy.NewRoundRobin)
	case "failover":
		return decode(body, "failover", strategy.FailoverOptions{Probe: probe}, strategy.NewFailover)
	default:
		return Config{}, fmt.Errorf("unknown selection.strategy %q", header.Selection.Strategy)
	}
}

func decode[Options any](body []byte, name string, defaults Options, build func(Options) (strategy.Strategy, error)) (Config, error) {
	input := configFile[Options]{
		Subscription: subscription.Config{Refresh: 6 * time.Hour},
		SOCKS5:       socks5.Config{Listen: "127.0.0.1:1080"},
		Selection:    selection[Options]{Strategy: name, Options: defaults},
	}
	decoder := yaml.NewDecoder(bytes.NewReader(body))
	decoder.KnownFields(true)
	if err := decoder.Decode(&input); err != nil {
		return Config{}, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return Config{}, errors.New("configuration must contain a single YAML document")
	}
	if err := input.Subscription.Validate(); err != nil {
		return Config{}, err
	}
	if err := input.SOCKS5.Validate(); err != nil {
		return Config{}, err
	}
	active, err := build(input.Selection.Options)
	if err != nil {
		return Config{}, err
	}
	return Config{
		Subscription: input.Subscription,
		SOCKS5:       input.SOCKS5,
		StrategyName: name,
		Strategy:     active,
	}, nil
}
