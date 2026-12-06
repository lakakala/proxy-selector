package speedtest

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// ByteSize represents a non-negative byte count supporting integer and unit-suffixed values
// such as 4194304, "8MiB", "10MB", "512KiB", or "0".
type ByteSize uint64

func ParseByteSize(raw string) (ByteSize, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, errors.New("byte size must be non-empty")
	}
	if strings.HasPrefix(s, "-") {
		return 0, fmt.Errorf("byte size %q must be nonnegative", raw)
	}
	numStr, unit := splitNumberUnit(s)
	if numStr == "" {
		return 0, fmt.Errorf("invalid byte size %q", raw)
	}
	var mult float64
	switch strings.ToLower(unit) {
	case "", "b":
		mult = 1
	case "k", "kb":
		mult = 1_000
	case "kib":
		mult = 1 << 10
	case "m", "mb":
		mult = 1_000_000
	case "mib":
		mult = 1 << 20
	case "g", "gb":
		mult = 1_000_000_000
	case "gib":
		mult = 1 << 30
	default:
		return 0, fmt.Errorf("invalid byte size unit %q in %q", unit, raw)
	}

	if !strings.ContainsAny(numStr, ".eE") {
		v, err := strconv.ParseUint(numStr, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid byte size %q", raw)
		}
		m := uint64(mult)
		if m > 0 && v > math.MaxUint64/m {
			return 0, fmt.Errorf("byte size %q overflows uint64", raw)
		}
		return ByteSize(v * m), nil
	}
	f, err := strconv.ParseFloat(numStr, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || f < 0 {
		return 0, fmt.Errorf("invalid byte size %q", raw)
	}
	scaled := math.Round(f * mult)
	if scaled > float64(math.MaxUint64) || math.IsInf(scaled, 0) {
		return 0, fmt.Errorf("byte size %q overflows uint64", raw)
	}
	if f > 0 && scaled == 0 {
		return 1, nil
	}
	return ByteSize(scaled), nil
}

func (b *ByteSize) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind != yaml.ScalarNode {
		return errors.New("byte size must be a non-negative integer or size string")
	}
	switch value.Tag {
	case "!!int":
		var v int64
		if err := value.Decode(&v); err == nil {
			if v < 0 {
				return errors.New("byte size must be nonnegative")
			}
			*b = ByteSize(v)
			return nil
		}
		var u uint64
		if err := value.Decode(&u); err != nil {
			return errors.New("byte size must be a valid non-negative integer")
		}
		*b = ByteSize(u)
		return nil
	case "!!str":
		var raw string
		if err := value.Decode(&raw); err != nil {
			return err
		}
		parsed, err := ParseByteSize(raw)
		if err != nil {
			return err
		}
		*b = parsed
		return nil
	default:
		return errors.New("byte size must be a non-negative integer or size string")
	}
}

func (b *ByteSize) Set(raw string) error {
	parsed, err := ParseByteSize(raw)
	if err != nil {
		return err
	}
	*b = parsed
	return nil
}

func (b ByteSize) String() string {
	v := uint64(b)
	switch {
	case v == 0:
		return "0B"
	case v%(1<<30) == 0:
		return fmt.Sprintf("%dGiB", v/(1<<30))
	case v%(1<<20) == 0:
		return fmt.Sprintf("%dMiB", v/(1<<20))
	case v%(1<<10) == 0:
		return fmt.Sprintf("%dKiB", v/(1<<10))
	default:
		return fmt.Sprintf("%dB", v)
	}
}

// Bandwidth represents a throughput rate stored internally in bytes per second.
// YAML strings accept bit rates (bps, Kbps, Mbps, Gbps) and byte rates
// (B/s, KB/s, KiB/s, MB/s, MiB/s, GB/s, GiB/s). Plain integers represent bytes per second.
type Bandwidth uint64

func ParseBandwidth(raw string) (Bandwidth, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, errors.New("bandwidth must be non-empty")
	}
	if strings.HasPrefix(s, "-") {
		return 0, fmt.Errorf("bandwidth %q must be nonnegative", raw)
	}
	numStr, unit := splitNumberUnit(s)
	if numStr == "" {
		return 0, fmt.Errorf("invalid bandwidth %q", raw)
	}
	f, err := strconv.ParseFloat(numStr, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || f < 0 {
		return 0, fmt.Errorf("invalid bandwidth %q", raw)
	}

	var bytesPerSec float64
	switch strings.ToLower(unit) {
	case "", "b/s":
		bytesPerSec = f
	case "kb/s":
		bytesPerSec = f * 1_000
	case "kib/s":
		bytesPerSec = f * (1 << 10)
	case "mb/s":
		bytesPerSec = f * 1_000_000
	case "mib/s":
		bytesPerSec = f * (1 << 20)
	case "gb/s":
		bytesPerSec = f * 1_000_000_000
	case "gib/s":
		bytesPerSec = f * (1 << 30)
	case "bps":
		bytesPerSec = f / 8
	case "kbps":
		bytesPerSec = (f * 1_000) / 8
	case "mbps":
		bytesPerSec = (f * 1_000_000) / 8
	case "gbps":
		bytesPerSec = (f * 1_000_000_000) / 8
	default:
		return 0, fmt.Errorf("invalid bandwidth unit %q in %q", unit, raw)
	}

	if math.IsInf(bytesPerSec, 0) || bytesPerSec > float64(math.MaxUint64) {
		return 0, fmt.Errorf("bandwidth %q overflows uint64", raw)
	}
	rounded := math.Round(bytesPerSec)
	if f > 0 && rounded == 0 {
		return 1, nil
	}
	return Bandwidth(rounded), nil
}

func (b *Bandwidth) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind != yaml.ScalarNode {
		return errors.New("bandwidth must be a non-negative integer or rate string")
	}
	switch value.Tag {
	case "!!int":
		var v int64
		if err := value.Decode(&v); err == nil {
			if v < 0 {
				return errors.New("bandwidth must be nonnegative")
			}
			*b = Bandwidth(v)
			return nil
		}
		var u uint64
		if err := value.Decode(&u); err != nil {
			return errors.New("bandwidth must be a valid non-negative integer")
		}
		*b = Bandwidth(u)
		return nil
	case "!!str":
		var raw string
		if err := value.Decode(&raw); err != nil {
			return err
		}
		parsed, err := ParseBandwidth(raw)
		if err != nil {
			return err
		}
		*b = parsed
		return nil
	default:
		return errors.New("bandwidth must be a non-negative integer or rate string")
	}
}

func (b Bandwidth) BytesPerSec() uint64 {
	return uint64(b)
}

func (b Bandwidth) Mbps() float64 {
	return float64(b) * 8 / 1_000_000
}

func (b Bandwidth) String() string {
	return FormatBandwidth(uint64(b))
}

// FormatBandwidth formats a bytes/second throughput into a concise bit-rate string.
func FormatBandwidth(bytesPerSec uint64) string {
	if bytesPerSec == 0 {
		return "0bps"
	}
	bitsPerSec := float64(bytesPerSec) * 8
	switch {
	case bitsPerSec >= 1_000_000_000:
		return fmt.Sprintf("%.2fGbps", bitsPerSec/1_000_000_000)
	case bitsPerSec >= 1_000_000:
		return fmt.Sprintf("%.2fMbps", bitsPerSec/1_000_000)
	case bitsPerSec >= 1_000:
		return fmt.Sprintf("%.2fKbps", bitsPerSec/1_000)
	default:
		return fmt.Sprintf("%.0fbps", bitsPerSec)
	}
}

func splitNumberUnit(s string) (num string, unit string) {
	i := 0
	seenDot := false
	for i < len(s) {
		c := s[i]
		if c >= '0' && c <= '9' {
			i++
			continue
		}
		if c == '.' && !seenDot {
			seenDot = true
			i++
			continue
		}
		break
	}
	return s[:i], strings.TrimSpace(s[i:])
}
