package control

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"gopkg.in/yaml.v3"
)

const (
	DefaultSocketName   = "control.sock"
	SystemDefaultSocket = "/var/lib/proxy-selector/control.sock"
	DevDefaultSocket    = "./data/control.sock"
	SocketEnvVar        = "PROXY_SELECTOR_SOCKET"
	// MaxSocketPathLen leaves room for the OS sockaddr_un NUL terminator (104 bytes on BSD/macOS, 108 on Linux).
	MaxSocketPathLen = 103
)

// ValidateSocketPath verifies that path is non-empty and within OS Unix domain socket limits.
func ValidateSocketPath(path string) error {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return errors.New("control socket path must be non-empty")
	}
	if len(trimmed) > MaxSocketPathLen {
		return fmt.Errorf("control socket path %q is too long (%d bytes; Unix domain sockets support at most %d bytes); set control.socket to a shorter path", trimmed, len(trimmed), MaxSocketPathLen)
	}
	return nil
}

// ResolveSocketFromConfig extracts the effective control socket path from a YAML config file
// without importing the full proxy configuration graph.
func ResolveSocketFromConfig(configPath string) (string, error) {
	body, err := os.ReadFile(configPath)
	if err != nil {
		return "", fmt.Errorf("read config %s: %w", configPath, err)
	}
	var raw struct {
		Data    string `yaml:"data"`
		Control *struct {
			Enabled *bool  `yaml:"enabled"`
			Socket  string `yaml:"socket"`
		} `yaml:"control"`
	}
	if err := yaml.Unmarshal(body, &raw); err != nil {
		return "", fmt.Errorf("parse config %s: %w", configPath, err)
	}
	if raw.Control != nil && raw.Control.Enabled != nil && !*raw.Control.Enabled {
		return "", fmt.Errorf("control socket is disabled in %s", configPath)
	}
	var sock string
	if raw.Control != nil && strings.TrimSpace(raw.Control.Socket) != "" {
		sock = filepath.Clean(strings.TrimSpace(raw.Control.Socket))
	} else if data := strings.TrimSpace(raw.Data); data != "" {
		sock = filepath.Join(filepath.Clean(data), DefaultSocketName)
	} else {
		return "", fmt.Errorf("config %s does not specify control.socket or data directory", configPath)
	}
	if !filepath.IsAbs(sock) {
		abs, err := filepath.Abs(filepath.Join(filepath.Dir(configPath), sock))
		if err != nil {
			return "", fmt.Errorf("resolve control socket path: %w", err)
		}
		sock = abs
	}
	return sock, nil
}

// DiscoverSocket resolves the target Unix domain socket using explicit flags, config file,
// environment variable, or well-known default socket paths.
func DiscoverSocket(explicitSocket, configPath string) (string, error) {
	if s := strings.TrimSpace(explicitSocket); s != "" {
		return s, nil
	}
	if c := strings.TrimSpace(configPath); c != "" {
		return ResolveSocketFromConfig(c)
	}
	if env := strings.TrimSpace(os.Getenv(SocketEnvVar)); env != "" {
		return env, nil
	}
	defaults := []string{SystemDefaultSocket, DevDefaultSocket}
	for _, candidate := range defaults {
		if info, err := os.Lstat(candidate); err == nil && info.Mode()&os.ModeSocket != 0 {
			return candidate, nil
		}
	}
	return "", fmt.Errorf("control socket not found (checked %s, %s); pass -s/--socket, -c/--config, or set %s", SystemDefaultSocket, DevDefaultSocket, SocketEnvVar)
}
