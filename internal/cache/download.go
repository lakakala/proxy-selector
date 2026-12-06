package cache

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
)

func ValidateURL(link string) error {
	parsed, err := url.Parse(link)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Hostname() == "" {
		return errors.New("must be an HTTP(S) URL")
	}
	return nil
}

func Download(ctx context.Context, link string, limit int64) ([]byte, error) {
	return DownloadWithClient(ctx, http.DefaultClient, link, limit)
}

func DownloadWithClient(ctx context.Context, client *http.Client, link string, limit int64) ([]byte, error) {
	if client == nil {
		client = http.DefaultClient
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, link, nil)
	if err != nil {
		return nil, errors.New("invalid HTTP request")
	}
	request.Header.Set("User-Agent", "proxy-selector")
	response, err := client.Do(request)
	if err != nil {
		var requestErr *url.Error
		if errors.As(err, &requestErr) {
			err = requestErr.Err
		}
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", response.StatusCode)
	}
	return readLimited(response.Body, limit)
}
