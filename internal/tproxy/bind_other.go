//go:build !linux

package tproxy

import (
	"context"
	"errors"

	"proxy-selector/internal/forward"
	"proxy-selector/internal/input"
)

func (c Config) Bind(context.Context, forward.Router) (input.Endpoint, error) {
	return nil, errors.New("tproxy input requires Linux")
}
