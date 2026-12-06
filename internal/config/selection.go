package config

import (
	"fmt"
	"time"

	"gopkg.in/yaml.v3"

	"proxy-selector/internal/strategy"
)

const defaultStrategy = "sticky"

type Selection struct {
	Name  string
	Stage strategy.Stage
}

type selectionFile struct {
	selection Selection
}

type selectionFields[Options any] struct {
	Strategy string  `yaml:"strategy"`
	Options  Options `yaml:"options"`
}

func (file *selectionFile) UnmarshalYAML(decode func(any) error) error {
	header := selectionFields[yaml.Node]{Strategy: defaultStrategy}
	if err := decode(&header); err != nil {
		return err
	}
	probe := strategy.DefaultProbeOptions()
	var active strategy.Stage
	var err error
	switch header.Strategy {
	case defaultStrategy:
		active, err = decodeSelection(decode, defaultStickyOptions(), strategy.NewSticky)
	case "lowest_latency":
		active, err = decodeSelection(decode, strategy.LowestLatencyOptions{Probe: probe}, strategy.NewLowestLatency)
	case "highest_bandwidth":
		active, err = decodeSelection(decode, strategy.HighestBandwidthOptions{Probe: probe}, strategy.NewHighestBandwidth)
	case "round_robin":
		active, err = decodeSelection(decode, strategy.RoundRobinOptions{Probe: probe, BatchSize: 1}, strategy.NewRoundRobin)
	case "failover":
		active, err = decodeSelection(decode, strategy.FailoverOptions{Probe: probe}, strategy.NewFailover)
	default:
		return fmt.Errorf("unknown selection.strategy %q", header.Strategy)
	}
	if err != nil {
		return err
	}
	file.selection = Selection{Name: header.Strategy, Stage: active}
	return nil
}

func defaultStickyOptions() strategy.StickyOptions {
	return strategy.StickyOptions{Probe: strategy.DefaultProbeOptions(), TTL: 5 * time.Minute}
}

func decodeSelection[Options any](decode func(any) error, defaults Options, build func(Options) (strategy.Stage, error)) (strategy.Stage, error) {
	wire := selectionFields[Options]{Options: defaults}
	if err := decode(&wire); err != nil {
		return nil, err
	}
	return build(wire.Options)
}
