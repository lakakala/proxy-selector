package subscription

import (
	"context"
	"errors"
	"fmt"
	"time"

	"proxy-selector/internal/cache"
)

const (
	MaxBodySize  = 4 << 20
	fetchTimeout = 10 * time.Second
)

type Config struct {
	URL     string        `yaml:"url"`
	Refresh time.Duration `yaml:"refresh"`
}

func DefaultConfig() Config {
	return Config{Refresh: 6 * time.Hour}
}

func (c Config) Validate() error {
	if c.Refresh <= 0 {
		return errors.New("subscription.refresh must be positive")
	}
	if err := cache.ValidateURL(c.URL); err != nil {
		return fmt.Errorf("subscription.url %w", err)
	}
	return nil
}

func Fetch(ctx context.Context, link string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, fetchTimeout)
	defer cancel()
	body, err := cache.Download(ctx, link, MaxBodySize)
	if err != nil {
		return nil, fmt.Errorf("download subscription: %w", err)
	}
	return body, nil
}
