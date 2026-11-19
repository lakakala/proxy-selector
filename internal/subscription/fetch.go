package subscription

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

const (
	maxBodySize  = 4 << 20
	fetchTimeout = 10 * time.Second
)

type Config struct {
	URL     string        `yaml:"url"`
	Refresh time.Duration `yaml:"refresh"`
}

func (c Config) Validate() error {
	if c.Refresh <= 0 {
		return errors.New("subscription.refresh must be positive")
	}
	_, _, err := source(c.URL)
	return err
}

func source(value string) (remote bool, path string, err error) {
	if strings.TrimSpace(value) == "" {
		return false, "", errors.New("subscription.url is required")
	}
	if !strings.Contains(value, "://") {
		return false, value, nil
	}
	u, err := url.Parse(value)
	if err != nil {
		return false, "", errors.New("invalid subscription.url")
	}
	switch u.Scheme {
	case "http", "https":
		if u.Hostname() != "" {
			return true, "", nil
		}
	case "file":
		if (u.Host == "" || u.Host == "localhost") && u.Path != "" {
			return false, u.Path, nil
		}
	}
	return false, "", errors.New("subscription.url must be an HTTP(S) URL, local path or file URL")
}

// Load fetches and parses one subscription. The caller can retain its current
// pool if the source failed or produced no usable entries.
func Load(ctx context.Context, value string) (nodes []Node, skipped int, err error) {
	remote, path, err := source(value)
	if err != nil {
		return nil, 0, err
	}
	var body []byte
	if remote {
		body, err = fetchHTTP(ctx, value)
	} else {
		body, err = readFile(path)
	}
	if err != nil {
		return nil, 0, err
	}
	nodes, parseErrors := Parse(Decode(body))
	if len(nodes) == 0 {
		return nil, len(parseErrors), errors.New("subscription contains no usable nodes")
	}
	return nodes, len(parseErrors), nil
}

func fetchHTTP(ctx context.Context, source string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, fetchTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, source, nil)
	if err != nil {
		return nil, errors.New("invalid subscription HTTP request")
	}
	req.Header.Set("User-Agent", "proxy-selector")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		var requestErr *url.Error
		if errors.As(err, &requestErr) {
			err = requestErr.Err
		}
		return nil, fmt.Errorf("download subscription: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("subscription returned HTTP %d", resp.StatusCode)
	}
	return readLimited(resp.Body)
}

func readFile(path string) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("subscription path must name a regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return readLimited(file)
}

func readLimited(reader io.Reader) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(reader, maxBodySize+1))
	if err != nil {
		return nil, fmt.Errorf("read subscription: %w", err)
	}
	if len(raw) > maxBodySize {
		return nil, errors.New("subscription exceeds the 4 MiB size limit")
	}
	return raw, nil
}
