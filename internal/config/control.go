package config

import (
	"errors"
	"path/filepath"
	"strings"

	"proxy-selector/internal/control"
)

type ControlConfig struct {
	Enabled bool
	Socket  string
}

type controlFile struct {
	Enabled *bool  `yaml:"enabled"`
	Socket  string `yaml:"socket"`
}

func (f *controlFile) parse(dataDir string) (ControlConfig, error) {
	if f != nil && f.Enabled != nil && !*f.Enabled {
		return ControlConfig{Enabled: false}, nil
	}
	var sock string
	if f != nil && strings.TrimSpace(f.Socket) != "" {
		sock = filepath.Clean(strings.TrimSpace(f.Socket))
	} else if dataDir != "" {
		sock = filepath.Join(dataDir, control.DefaultSocketName)
	} else {
		if f != nil && f.Enabled != nil && *f.Enabled {
			return ControlConfig{}, errors.New("control.socket must be set when control.enabled is true without data directory")
		}
		return ControlConfig{Enabled: false}, nil
	}
	return ControlConfig{Enabled: true, Socket: sock}, nil
}
