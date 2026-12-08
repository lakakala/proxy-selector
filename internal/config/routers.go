package config

import (
	"errors"
	"fmt"
	"strings"
	"sync"

	"gopkg.in/yaml.v3"

	"proxy-selector/internal/geodata"
	"proxy-selector/internal/routing"
)

type matcherFile struct {
	match    routing.Matcher
	required geodata.Requirements
}

type routerFile struct {
	matcherFile
	ruleType  string
	outputKey yaml.Node
}

type conditionFile struct {
	matcherFile
}

type routerFields[Options any] struct {
	Type      string    `yaml:"type"`
	Options   Options   `yaml:"options"`
	OutputKey yaml.Node `yaml:"output_key"`
}

type routerFactory struct {
	logical bool
	decode  func(func(any) error) (routerFile, error)
}

var routerFactories = make(map[string]routerFactory)
var routerFactoriesMu sync.RWMutex

// RegisterRouter associates a YAML type with a factory for its typed options.
// Register new types before calling Parse or Load. The factory runs once per matcher.
func RegisterRouter[Options any](name string, build func(Options) (routing.Matcher, error)) error {
	if build == nil {
		return errors.New("router registration requires a name and factory")
	}
	return registerRouter(name, false, func(options Options) (routing.Matcher, geodata.Requirements, error) {
		match, err := build(options)
		return match, geodata.Requirements{}, err
	})
}

func registerRouter[Options any](name string, logical bool, build func(Options) (routing.Matcher, geodata.Requirements, error)) error {
	if strings.TrimSpace(name) == "" || build == nil {
		return errors.New("router registration requires a name and factory")
	}
	routerFactoriesMu.Lock()
	defer routerFactoriesMu.Unlock()
	if _, exists := routerFactories[name]; exists {
		return fmt.Errorf("router type %q is already registered", name)
	}
	routerFactories[name] = routerFactory{
		logical: logical,
		decode: func(decode func(any) error) (routerFile, error) {
			var wire routerFields[Options]
			if err := decode(&wire); err != nil {
				return routerFile{}, err
			}
			match, required, err := build(wire.Options)
			if err != nil {
				return routerFile{}, fmt.Errorf("%s router: %w", name, err)
			}
			if match == nil {
				return routerFile{}, fmt.Errorf("router type %q returned a nil matcher", name)
			}
			return routerFile{
				matcherFile: matcherFile{match: match, required: required},
				ruleType:    name,
				outputKey:   wire.OutputKey,
			}, nil
		},
	}
	return nil
}

func (file *routerFile) UnmarshalYAML(decode func(any) error) error {
	parsed, err := decodeRouter(decode, false)
	if err != nil {
		return err
	}
	*file = parsed
	return nil
}

func (file *conditionFile) UnmarshalYAML(decode func(any) error) error {
	parsed, err := decodeRouter(decode, true)
	if err != nil {
		return err
	}
	file.matcherFile = parsed.matcherFile
	return nil
}

func decodeRouter(decode func(any) error, condition bool) (routerFile, error) {
	// Leave the options opaque until the registered type has been checked.
	// Use the same strict YAML decoder when reading the typed options.
	var header routerFields[yaml.Node]
	if err := decode(&header); err != nil {
		return routerFile{}, err
	}
	routerFactoriesMu.RLock()
	factory, exists := routerFactories[header.Type]
	routerFactoriesMu.RUnlock()
	if !exists {
		return routerFile{}, fmt.Errorf("unknown router type %q", header.Type)
	}
	if condition {
		if header.OutputKey.Kind != 0 {
			return routerFile{}, errors.New("a router condition cannot specify output_key")
		}
		if factory.logical {
			return routerFile{}, fmt.Errorf("logical router %q cannot be used as a condition", header.Type)
		}
	}
	return factory.decode(decode)
}

func parseRouters(files []*routerFile, outputIndex map[string]int, required *geodata.Requirements) (routing.Rules, error) {
	if len(files) == 0 {
		return nil, errors.New("routers must be a non-empty list")
	}
	rules := make(routing.Rules, 0, len(files))
	for i, file := range files {
		if file == nil {
			return nil, fmt.Errorf("routers[%d] must specify a router", i)
		}
		rule, err := file.parse(outputIndex)
		if err != nil {
			return nil, fmt.Errorf("routers[%d].%w", i, err)
		}
		required.Add(file.required)
		rules = append(rules, rule)
	}
	return rules, nil
}

func (file *routerFile) parse(outputIndex map[string]int) (routing.Rule, error) {
	var key string
	if file.outputKey.ShortTag() != "!!str" || file.outputKey.Decode(&key) != nil || strings.TrimSpace(key) == "" {
		return routing.Rule{}, errors.New("output_key must specify one output key")
	}
	index, exists := outputIndex[key]
	if !exists {
		return routing.Rule{}, fmt.Errorf("output_key references unknown output %q", key)
	}
	return routing.Rule{Type: file.ruleType, Match: file.match, OutputIndex: index}, nil
}
