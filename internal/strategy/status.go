package strategy

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

type statusRange struct {
	min int
	max int
}

// ExpectedStatus matches HTTP response status codes using mihomo-compatible
// expressions such as "*", "204", "200/302", "200-299", or "200/302/400-503".
type ExpectedStatus struct {
	raw    string
	any    bool
	ranges []statusRange
}

func defaultExpectedStatus() ExpectedStatus {
	return ExpectedStatus{
		raw:    "200-299",
		ranges: []statusRange{{min: 200, max: 299}},
	}
}

func ParseExpectedStatus(expr string) (ExpectedStatus, error) {
	trimmed := strings.TrimSpace(expr)
	if trimmed == "" {
		return ExpectedStatus{}, errors.New("selection.options.probe.options.expected_status must be non-empty")
	}
	if trimmed == "*" {
		return ExpectedStatus{raw: "*", any: true}, nil
	}
	parts := strings.Split(trimmed, "/")
	ranges := make([]statusRange, 0, len(parts))
	for _, part := range parts {
		token := strings.TrimSpace(part)
		if token == "" {
			return ExpectedStatus{}, fmt.Errorf("selection.options.probe.options.expected_status %q contains an empty status entry", expr)
		}
		if strings.Contains(token, "-") {
			bounds := strings.Split(token, "-")
			if len(bounds) != 2 {
				return ExpectedStatus{}, fmt.Errorf("selection.options.probe.options.expected_status %q has invalid range %q", expr, token)
			}
			lo, err := parseStatusCode(bounds[0])
			if err != nil {
				return ExpectedStatus{}, fmt.Errorf("selection.options.probe.options.expected_status %q: %w", expr, err)
			}
			hi, err := parseStatusCode(bounds[1])
			if err != nil {
				return ExpectedStatus{}, fmt.Errorf("selection.options.probe.options.expected_status %q: %w", expr, err)
			}
			if lo > hi {
				return ExpectedStatus{}, fmt.Errorf("selection.options.probe.options.expected_status %q has inverted range %d-%d", expr, lo, hi)
			}
			ranges = append(ranges, statusRange{min: lo, max: hi})
			continue
		}
		code, err := parseStatusCode(token)
		if err != nil {
			return ExpectedStatus{}, fmt.Errorf("selection.options.probe.options.expected_status %q: %w", expr, err)
		}
		ranges = append(ranges, statusRange{min: code, max: code})
	}
	return ExpectedStatus{raw: trimmed, ranges: ranges}, nil
}

func parseStatusCode(raw string) (int, error) {
	token := strings.TrimSpace(raw)
	if token == "" {
		return 0, errors.New("empty HTTP status code")
	}
	code, err := strconv.Atoi(token)
	if err != nil || code < 100 || code > 599 {
		return 0, fmt.Errorf("invalid HTTP status code %q (must be 100-599)", raw)
	}
	return code, nil
}

func (e ExpectedStatus) isZero() bool {
	return !e.any && len(e.ranges) == 0 && e.raw == ""
}

func (e ExpectedStatus) Match(code int) bool {
	if e.isZero() {
		return code >= 200 && code < 300
	}
	if e.any {
		return true
	}
	for _, r := range e.ranges {
		if code >= r.min && code <= r.max {
			return true
		}
	}
	return false
}

func (e ExpectedStatus) String() string {
	if e.raw == "" {
		return "200-299"
	}
	return e.raw
}

func (e *ExpectedStatus) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind != yaml.ScalarNode {
		return errors.New("selection.options.probe.options.expected_status must be a status code or expression")
	}
	var raw string
	switch value.Tag {
	case "!!str":
		if err := value.Decode(&raw); err != nil {
			return err
		}
	case "!!int":
		var code int
		if err := value.Decode(&code); err != nil {
			return errors.New("selection.options.probe.options.expected_status must be a valid HTTP status code")
		}
		raw = strconv.Itoa(code)
	default:
		return errors.New("selection.options.probe.options.expected_status must be a string or integer")
	}
	parsed, err := ParseExpectedStatus(raw)
	if err != nil {
		return err
	}
	*e = parsed
	return nil
}
