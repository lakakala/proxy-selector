// Package cache stores validated downloads in the project's data directory.
package cache

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

func Key(link string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(link)))
}

func Read(path string, limit int64) ([]byte, time.Time, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, time.Time{}, err
	}
	if !info.Mode().IsRegular() {
		return nil, time.Time{}, errors.New("cache entry must be a regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, time.Time{}, err
	}
	defer file.Close()
	// Use the timestamp of the open file, even if another writer replaces it.
	info, err = file.Stat()
	if err != nil {
		return nil, time.Time{}, err
	}
	if info.Size() > limit {
		return nil, time.Time{}, sizeError(limit)
	}
	body, err := readLimited(file, limit)
	return body, info.ModTime(), err
}

func Replace(ctx context.Context, path string, body []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	temp, err := os.CreateTemp(dir, ".download-*")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	_, writeErr := temp.Write(body)
	var syncErr error
	if writeErr == nil {
		syncErr = temp.Sync()
	}
	if err := errors.Join(writeErr, syncErr, temp.Close(), ctx.Err()); err != nil {
		return err
	}
	return os.Rename(temp.Name(), path)
}

func readLimited(reader io.Reader, limit int64) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > limit {
		return nil, sizeError(limit)
	}
	return body, nil
}

func sizeError(limit int64) error {
	return fmt.Errorf("data exceeds the %d MiB size limit", limit>>20)
}
