package frpinput

import (
	"bytes"
	"context"
	"log/slog"
	"strings"

	frplog "github.com/fatedier/frp/pkg/util/log"
	goliblog "github.com/fatedier/golib/log"
)

// Redirect frp's package-global logger once at package init time so concurrent
// endpoints or tests never race on frplog.Logger, while filtering dynamically
// through slog.Default().
func init() {
	frplog.Logger = goliblog.New(
		goliblog.WithOutput(slogBridgeWriter{}),
		goliblog.WithLevel(goliblog.DebugLevel),
	)
}

type slogBridgeWriter struct{}

func (slogBridgeWriter) Write(p []byte) (int, error) {
	logger := slog.Default()
	for raw := range bytes.SplitSeq(p, []byte{'\n'}) {
		line := strings.TrimSpace(string(raw))
		if line == "" {
			continue
		}
		level, msg := parseFRPLogLine(line)
		if msg == "" || !logger.Enabled(context.Background(), level) {
			continue
		}
		logger.Log(context.Background(), level, msg, "component", "frp")
	}
	return len(p), nil
}

func parseFRPLogLine(line string) (slog.Level, string) {
	markers := []struct {
		token string
		level slog.Level
	}{
		{"[E]", slog.LevelError},
		{"[W]", slog.LevelWarn},
		{"[I]", slog.LevelInfo},
		{"[D]", slog.LevelDebug},
		{"[T]", slog.LevelDebug},
	}
	for _, m := range markers {
		if idx := strings.Index(line, m.token); idx >= 0 {
			rest := strings.TrimSpace(line[idx+len(m.token):])
			return m.level, rest
		}
	}
	return slog.LevelInfo, line
}
