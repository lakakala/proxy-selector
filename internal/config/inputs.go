package config

import (
	"errors"
	"fmt"

	"gopkg.in/yaml.v3"

	"proxy-selector/internal/frpvmess"
	"proxy-selector/internal/httpproxy"
	"proxy-selector/internal/input"
	"proxy-selector/internal/mixed"
	"proxy-selector/internal/socks5"
	"proxy-selector/internal/tcpforward"
	"proxy-selector/internal/tproxy"
	"proxy-selector/internal/vmessinput"
)

type legacySOCKS5 struct {
	options socks5.Config
}

func (legacy *legacySOCKS5) UnmarshalYAML(decode func(any) error) error {
	legacy.options = socks5.DefaultConfig()
	return decode(&legacy.options)
}

type inputFile struct {
	entry input.Entry
}

// The YAML callback reuses the enclosing strict decoder and preserves scalar
// values and anchors while selecting the type of the options.
func (file *inputFile) UnmarshalYAML(decode func(any) error) error {
	var header struct {
		Type    string    `yaml:"type"`
		Options yaml.Node `yaml:"options"`
	}
	if err := decode(&header); err != nil {
		return err
	}
	var err error
	switch header.Type {
	case "socks5":
		file.entry, err = decodeInput(decode, socks5.DefaultConfig())
	case "http":
		file.entry, err = decodeInput(decode, httpproxy.DefaultConfig())
	case "mixed":
		file.entry, err = decodeInput(decode, mixed.DefaultConfig())
	case "vmess":
		file.entry, err = decodeInput(decode, vmessinput.DefaultConfig())
	case "frp_vmess":
		file.entry, err = decodeInput(decode, frpvmess.DefaultConfig())
	case "tproxy":
		file.entry, err = decodeInput(decode, tproxy.DefaultConfig())
	case "tcp_forward":
		file.entry, err = decodeInput(decode, tcpforward.DefaultConfig())
	default:
		return fmt.Errorf("unknown input type %q", header.Type)
	}
	return err
}

func decodeInput[Options input.Options](decode func(any) error, defaults Options) (input.Entry, error) {
	wire := struct {
		Type    string  `yaml:"type"`
		Options Options `yaml:"options"`
	}{Options: defaults}
	if err := decode(&wire); err != nil {
		return input.Entry{}, err
	}
	return input.Entry{Type: wire.Type, Options: wire.Options}, nil
}

func parseInputs(files []*inputFile, legacy *legacySOCKS5) ([]input.Entry, error) {
	if files != nil {
		return parseInputEntries(files)
	}
	options := socks5.DefaultConfig()
	if legacy != nil {
		options = legacy.options
	}
	if err := options.Validate(); err != nil {
		return nil, err
	}
	return []input.Entry{{Type: "socks5", Options: options}}, nil
}

func parseInputEntries(files []*inputFile) ([]input.Entry, error) {
	if len(files) == 0 {
		return nil, errors.New("inputs must be a non-empty list")
	}
	entries := make([]input.Entry, 0, len(files))
	for i, file := range files {
		if file == nil {
			return nil, fmt.Errorf("inputs[%d] must specify an input type", i)
		}
		if err := file.entry.Options.Validate(); err != nil {
			return nil, fmt.Errorf("inputs[%d]: %w", i, err)
		}
		entries = append(entries, file.entry)
	}
	return entries, nil
}
