package config

import (
	"fmt"
	"log/slog"
	"strings"
)

const (
	LogFormatText = "text"
	LogFormatJSON = "json"
)

type LogConfig struct {
	Level  slog.Level
	Format string
}

func DefaultLogConfig() LogConfig {
	return LogConfig{
		Level:  slog.LevelInfo,
		Format: LogFormatText,
	}
}

type logFile struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

func (f *logFile) parse() (LogConfig, error) {
	cfg := DefaultLogConfig()
	if f == nil {
		return cfg, nil
	}
	if f.Level != "" {
		switch strings.ToLower(strings.TrimSpace(f.Level)) {
		case "debug":
			cfg.Level = slog.LevelDebug
		case "info":
			cfg.Level = slog.LevelInfo
		case "warn":
			cfg.Level = slog.LevelWarn
		case "error":
			cfg.Level = slog.LevelError
		default:
			return LogConfig{}, fmt.Errorf("log.level must be debug, info, warn, or error, got %q", f.Level)
		}
	}
	if f.Format != "" {
		switch strings.ToLower(strings.TrimSpace(f.Format)) {
		case LogFormatText:
			cfg.Format = LogFormatText
		case LogFormatJSON:
			cfg.Format = LogFormatJSON
		default:
			return LogConfig{}, fmt.Errorf("log.format must be text or json, got %q", f.Format)
		}
	}
	return cfg, nil
}
