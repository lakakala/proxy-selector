package config

import (
	"errors"
	"path/filepath"
	"strings"
	"time"
)

const (
	DefaultTrafficDatabaseName  = "traffic.db"
	DefaultTrafficRetentionDays = 30
	DefaultTrafficFlushInterval = 10 * time.Second
)

type TrafficStatsConfig struct {
	Enabled       bool
	Database      string
	RetentionDays int
	FlushInterval time.Duration
}

type trafficStatsFile struct {
	Enabled       *bool          `yaml:"enabled"`
	Database      string         `yaml:"database"`
	RetentionDays *int           `yaml:"retention_days"`
	FlushInterval *time.Duration `yaml:"flush_interval"`
}

func (f *trafficStatsFile) parse(dataDir string) (TrafficStatsConfig, error) {
	if f == nil {
		return TrafficStatsConfig{Enabled: false}, nil
	}

	retentionDays := DefaultTrafficRetentionDays
	if f.RetentionDays != nil {
		if *f.RetentionDays < 0 {
			return TrafficStatsConfig{}, errors.New("traffic_stats.retention_days must be non-negative")
		}
		retentionDays = *f.RetentionDays
	}

	flushInterval := DefaultTrafficFlushInterval
	if f.FlushInterval != nil {
		if *f.FlushInterval <= 0 {
			return TrafficStatsConfig{}, errors.New("traffic_stats.flush_interval must be positive")
		}
		flushInterval = *f.FlushInterval
	}

	if f.Enabled == nil || !*f.Enabled {
		return TrafficStatsConfig{Enabled: false}, nil
	}

	var dbPath string
	if raw := strings.TrimSpace(f.Database); raw != "" {
		dbPath = filepath.Clean(raw)
	} else if dataDir != "" {
		dbPath = filepath.Join(dataDir, DefaultTrafficDatabaseName)
	} else {
		return TrafficStatsConfig{}, errors.New("traffic_stats.database must be set when traffic_stats.enabled is true without data directory")
	}

	return TrafficStatsConfig{
		Enabled:       true,
		Database:      dbPath,
		RetentionDays: retentionDays,
		FlushInterval: flushInterval,
	}, nil
}
