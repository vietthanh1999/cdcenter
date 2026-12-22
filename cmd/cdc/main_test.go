package main

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
)

func TestExitStatus(t *testing.T) {
	t.Setenv("POSTGRES_DSN", "postgres://example.invalid/db")
	for _, tc := range []struct {
		name string
		args []string
		code int
		want string
	}{
		{"help", []string{"run", "--help"}, 0, "cdc run --config config.yaml"},
		{"example", []string{"run", "--config", "../../configs/example.yaml"}, 0, "Connectors: 1"},
		{"missing file", []string{"run", "--config", filepath.Join(t.TempDir(), "missing.yaml")}, 1, "open configuration"},
		{"missing flag", []string{"run"}, 1, "required flag"},
		{"missing value", []string{"run", "--config"}, 1, "config"},
		{"blank path", []string{"run", "--config= "}, 1, "non-empty"},
		{"unknown command", []string{"start"}, 1, "unknown command"},
		{"unknown flag", []string{"run", "--other"}, 1, "unknown flag"},
		{"extra argument", []string{"run", "--config=config.yaml", "extra"}, 1, "extra"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := run(tc.args, &stdout, &stderr)
			output, other := stdout.String(), stderr.String()
			if tc.code != 0 {
				output, other = other, output
			}
			if strings.Contains(stdout.String()+stderr.String(), "example.invalid") {
				t.Fatal("CLI exposed the DSN")
			}
			if code != tc.code || !strings.Contains(output, tc.want) || other != "" {
				t.Fatalf("exit %d, stdout %q, stderr %q", code, stdout.String(), stderr.String())
			}
		})
	}
}

func TestRunRejectsBlankExpandedDSN(t *testing.T) {
	t.Setenv("POSTGRES_DSN", "  ")
	var stdout, stderr bytes.Buffer
	code := run([]string{"run", "--config", "../../configs/example.yaml"}, &stdout, &stderr)
	if code != 1 || stdout.Len() != 0 || !strings.Contains(stderr.String(), "connectors[0].source.dsn") {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, stdout.String(), stderr.String())
	}
}
