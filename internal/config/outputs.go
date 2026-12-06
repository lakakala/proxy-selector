package config

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"

	"proxy-selector/internal/subscription"
)

const (
	OutputDirect    = "direct"
	OutputBlackhole = "blackhole"
)

// An Output supplies forwarding candidates or terminates a matched request.
type Output struct {
	Key          string
	Type         string
	Subscription subscription.Config
	Node         subscription.Node
	References   []int // indices into Config.Outputs for a virtual output
	Detour       *int  // index of the output used to reach this proxy
	Selection    *Selection
}

type outputFile struct {
	output     Output
	outputKeys []*string
	detour     yaml.Node
}

type outputFields[Options, Policy any] struct {
	Key       string    `yaml:"key"`
	Type      string    `yaml:"type"`
	Options   Options   `yaml:"options"`
	Selection Policy    `yaml:"selection"`
	Detour    yaml.Node `yaml:"detour"`
}

type virtualOptions struct {
	OutputKeys []*string `yaml:"output_key"`
}

func (file *outputFile) UnmarshalYAML(decode func(any) error) error {
	var header outputFields[yaml.Node, *selectionFile]
	if err := decode(&header); err != nil {
		return err
	}
	file.output.Key = header.Key
	file.output.Type = header.Type
	file.detour = header.Detour
	if header.Selection != nil {
		file.output.Selection = &header.Selection.selection
	}
	if header.Detour.Kind != 0 && (header.Type == OutputDirect || header.Type == OutputBlackhole || header.Type == "virtual") {
		return fmt.Errorf("%s output cannot configure detour", header.Type)
	}
	switch header.Type {
	case "url":
		options, err := decodeOutput(decode, subscription.DefaultConfig())
		if err != nil {
			return err
		}
		if err := options.Validate(); err != nil {
			return fmt.Errorf("url output: %w", err)
		}
		file.output.Subscription = options
	case subscription.TypeSOCKS5, subscription.TypeVMess:
		node, err := decodeStaticOutput(header.Type, decode)
		if err != nil {
			return fmt.Errorf("%s output: %w", header.Type, err)
		}
		file.output.Node = node
	case OutputDirect, OutputBlackhole:
		if header.Options.Kind != 0 && header.Options.ShortTag() != "!!map" {
			return fmt.Errorf("%s output options must be an empty mapping", header.Type)
		}
		builtin := outputFields[struct{}, yaml.Node]{}
		if err := decode(&builtin); err != nil {
			return fmt.Errorf("%s output: %w", header.Type, err)
		}
		if header.Type == OutputBlackhole && builtin.Selection.Kind != 0 {
			return errors.New("blackhole output cannot configure selection")
		}
	case "virtual":
		if header.Key == "" {
			return errors.New("virtual output requires a key")
		}
		options, err := decodeOutput(decode, virtualOptions{})
		if err != nil {
			return err
		}
		if len(options.OutputKeys) == 0 {
			return errors.New("virtual output options.output_key must be a non-empty list")
		}
		file.outputKeys = options.OutputKeys
	default:
		return fmt.Errorf("unknown output type %q", header.Type)
	}
	return nil
}

func decodeOutput[Options any](decode func(any) error, defaults Options) (Options, error) {
	wire := outputFields[Options, yaml.Node]{Options: defaults}
	err := decode(&wire)
	return wire.Options, err
}

func indexOutputs(outputs []Output, requireKeys bool) (map[string]int, error) {
	indices := make(map[string]int, len(outputs))
	for i, output := range outputs {
		if output.Key == "" {
			if requireKeys {
				return nil, fmt.Errorf("outputs[%d].key must be non-empty", i)
			}
			continue
		}
		if previous, exists := indices[output.Key]; exists {
			return nil, fmt.Errorf("outputs[%d].key %q duplicates outputs[%d].key", i, output.Key, previous)
		}
		indices[output.Key] = i
	}
	return indices, nil
}

func decodeStaticOutput(protocol string, decode func(any) error) (subscription.Node, error) {
	if protocol == subscription.TypeSOCKS5 {
		options, err := decodeOutput(decode, subscription.SOCKS5Options{})
		if err != nil {
			return subscription.Node{}, err
		}
		return options.Node()
	}
	options, err := decodeOutput(decode, subscription.VMessOptions{})
	if err != nil {
		return subscription.Node{}, err
	}
	return options.Node()
}

func parseOutputs(files []*outputFile, legacy subscription.Config) ([]Output, error) {
	if files == nil {
		if err := legacy.Validate(); err != nil {
			return nil, err
		}
		return []Output{{Type: "url", Subscription: legacy}}, nil
	}
	if len(files) == 0 {
		return nil, errors.New("outputs must be a non-empty list")
	}
	outputs := make([]Output, 0, len(files))
	for i, file := range files {
		if file == nil {
			return nil, fmt.Errorf("outputs[%d] must specify an output type", i)
		}
		outputs = append(outputs, file.output)
	}
	return outputs, nil
}

func resolveOutputReferences(files []*outputFile, outputs []Output, outputIndex map[string]int) error {
	for i, file := range files {
		if file.detour.Kind != 0 {
			var key string
			if file.detour.ShortTag() != "!!str" || file.detour.Decode(&key) != nil || strings.TrimSpace(key) == "" {
				return fmt.Errorf("outputs[%d].detour must specify one non-empty output key", i)
			}
			index, exists := outputIndex[key]
			if !exists {
				return fmt.Errorf("outputs[%d].detour references unknown output %q", i, key)
			}
			if outputs[index].Type == OutputBlackhole {
				return fmt.Errorf("outputs[%d].detour references blackhole output %q", i, key)
			}
			outputs[i].Detour = &index
		}
		if len(file.outputKeys) == 0 {
			continue
		}
		indices := make([]int, 0, len(file.outputKeys))
		seen := make(map[int]bool, len(file.outputKeys))
		for j, key := range file.outputKeys {
			if key == nil || *key == "" {
				return fmt.Errorf("outputs[%d].options.output_key[%d] must be non-empty", i, j)
			}
			index, exists := outputIndex[*key]
			if !exists {
				return fmt.Errorf("outputs[%d].options.output_key[%d] references unknown output %q", i, j, *key)
			}
			if outputs[index].Type == OutputBlackhole {
				return fmt.Errorf("outputs[%d].options.output_key[%d] references blackhole output %q", i, j, *key)
			}
			if seen[index] {
				return fmt.Errorf("outputs[%d].options.output_key[%d] repeats output %q", i, j, *key)
			}
			seen[index] = true
			indices = append(indices, index)
		}
		outputs[i].References = indices
	}
	return validateOutputCycles(outputs)
}

func validateOutputCycles(outputs []Output) error {
	const (
		visiting = iota + 1
		visited
	)
	state := make([]uint8, len(outputs))
	var visit func(int, []int) error
	visit = func(index int, path []int) error {
		switch state[index] {
		case visiting:
			cycle := path[slices.Index(path, index):]
			keys := make([]string, 0, len(cycle)+1)
			kind := "virtual output cycle"
			for _, item := range cycle {
				keys = append(keys, outputs[item].Key)
				if outputs[item].Detour != nil {
					kind = "output dependency cycle"
				}
			}
			keys = append(keys, outputs[index].Key)
			return fmt.Errorf("%s: %s", kind, strings.Join(keys, " -> "))
		case visited:
			return nil
		}
		state[index] = visiting
		path = append(path, index)
		for _, child := range outputs[index].References {
			if err := visit(child, path); err != nil {
				return err
			}
		}
		if detour := outputs[index].Detour; detour != nil {
			if err := visit(*detour, path); err != nil {
				return err
			}
		}
		state[index] = visited
		return nil
	}
	for i := range outputs {
		if err := visit(i, nil); err != nil {
			return err
		}
	}
	return nil
}
