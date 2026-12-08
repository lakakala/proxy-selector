package config

import (
	"errors"
	"fmt"

	"gopkg.in/yaml.v3"

	"proxy-selector/internal/geodata"
	"proxy-selector/internal/input"
	"proxy-selector/internal/routing"
)

type InputGroup struct {
	Inputs  []input.Entry
	Routers routing.Rules
}

type inputGroupFile struct {
	Inputs    []*inputFile  `yaml:"inputs"`
	Routers   []*routerFile `yaml:"routers"`
	Selection yaml.Node     `yaml:"selection"`
	OutputKey yaml.Node     `yaml:"output_key"`
}

func parseInputGroups(files []*inputGroupFile, outputIndex map[string]int, required *geodata.Requirements) ([]InputGroup, error) {
	if len(files) == 0 {
		return nil, errors.New("input_groups must be a non-empty list")
	}
	groups := make([]InputGroup, 0, len(files))
	for i, file := range files {
		if file == nil {
			return nil, fmt.Errorf("input_groups[%d] must specify a group", i)
		}
		group, err := file.parse(outputIndex, required)
		if err != nil {
			return nil, fmt.Errorf("input_groups[%d].%w", i, err)
		}
		groups = append(groups, group)
	}
	return groups, nil
}

func (file *inputGroupFile) parse(outputIndex map[string]int, required *geodata.Requirements) (InputGroup, error) {
	if file.Selection.Kind != 0 {
		return InputGroup{}, errors.New("selection has moved to outputs[].selection; use virtual outputs to compose strategies")
	}
	if file.OutputKey.Kind != 0 {
		return InputGroup{}, errors.New("output_key belongs on each router; use a virtual output to combine sources")
	}
	inputs, err := parseInputEntries(file.Inputs)
	if err != nil {
		return InputGroup{}, err
	}
	rules, err := parseRouters(file.Routers, outputIndex, required)
	if err != nil {
		return InputGroup{}, err
	}
	return InputGroup{Inputs: inputs, Routers: rules}, nil
}

func parseLegacyGroup(wire configFile, outputIndex int) (InputGroup, error) {
	inputs, err := parseInputs(wire.Inputs, wire.SOCKS5)
	if err != nil {
		return InputGroup{}, err
	}
	return InputGroup{Inputs: inputs, Routers: routing.Rules{{Type: "all", Match: matchAll, OutputIndex: outputIndex}}}, nil
}
