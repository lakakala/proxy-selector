package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestRunCLIVersion(t *testing.T) {
	orig := version
	version = "1.2.3"
	t.Cleanup(func() { version = orig })

	var stdout, stderr bytes.Buffer
	called := false
	err := runCLI(context.Background(), []string{"-version"}, &stdout, &stderr, func(context.Context, string) error {
		called = true
		return nil
	})
	if err != nil {
		t.Fatalf("runCLI(-version) error = %v", err)
	}
	if called {
		t.Fatal("runner should not be invoked when -version is passed")
	}
	if got := stdout.String(); got != "1.2.3\n" {
		t.Fatalf("stdout = %q, want %q", got, "1.2.3\n")
	}
	if stderr.Len() != 0 {
		t.Fatalf("unexpected stderr: %q", stderr.String())
	}
}

func TestRunCLIConfigFlag(t *testing.T) {
	var stdout, stderr bytes.Buffer
	var gotPath string
	err := runCLI(context.Background(), []string{"-c", "/etc/proxy-selector/config.yaml"}, &stdout, &stderr, func(_ context.Context, path string) error {
		gotPath = path
		return nil
	})
	if err != nil {
		t.Fatalf("runCLI(-c) error = %v", err)
	}
	if gotPath != "/etc/proxy-selector/config.yaml" {
		t.Fatalf("config path = %q, want %q", gotPath, "/etc/proxy-selector/config.yaml")
	}
}

func TestRunCLIHelpAndInvalidFlag(t *testing.T) {
	var stdout, stderr bytes.Buffer
	called := false
	err := runCLI(context.Background(), []string{"-h"}, &stdout, &stderr, func(context.Context, string) error {
		called = true
		return nil
	})
	if err != nil {
		t.Fatalf("runCLI(-h) error = %v", err)
	}
	if called {
		t.Fatal("runner should not be invoked on -h")
	}
	if !strings.Contains(stderr.String(), "-version") {
		t.Fatalf("usage output missing -version flag: %q", stderr.String())
	}

	stderr.Reset()
	err = runCLI(context.Background(), []string{"-unknown-flag"}, &stdout, &stderr, func(context.Context, string) error {
		called = true
		return nil
	})
	if err == nil {
		t.Fatal("expected error for unknown flag")
	}
	if called {
		t.Fatal("runner should not be invoked on flag error")
	}
}
