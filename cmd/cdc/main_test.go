package main

import (
	"bytes"
	"encoding/json"
	"os"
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
			code := runCLI(tc.args, &stdout, &stderr)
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
	code := runCLI([]string{"run", "--config", "../../configs/example.yaml"}, &stdout, &stderr)
	if code != 1 || stdout.Len() != 0 || !strings.Contains(stderr.String(), "connectors[0].source.dsn") {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, stdout.String(), stderr.String())
	}
}

func TestConnectorLogs(t *testing.T) {
	const password = "test-password-7b31"
	t.Setenv("POSTGRES_DSN", "postgres://user:"+password+"@example.invalid/db")
	var stdout, stderr bytes.Buffer
	code := runCLI([]string{"run", "--config", "../../configs/example.yaml"}, &stdout, &stderr)
	for _, secret := range []string{password, "postgres://", "example.invalid"} {
		if strings.Contains(stdout.String()+stderr.String(), secret) {
			t.Fatal("CLI exposed connection details")
		}
	}
	if code != 0 || !strings.Contains(stdout.String(), "Connectors: 1") {
		t.Fatal("expected a successful validation summary on stdout")
	}
	var entry map[string]string
	if err := json.Unmarshal(stderr.Bytes(), &entry); err != nil {
		t.Fatalf("expected a single JSON log on stderr: %v", err)
	}
	if len(entry) != 5 || entry["time"] == "" || entry["level"] != "INFO" ||
		entry["component"] != "config" || entry["connector"] != "order-service" ||
		entry["msg"] != "Connector configuration validated" {
		t.Fatal("unexpected connector log fields")
	}
}

func TestInvalidConfigDoesNotLogPartialSuccess(t *testing.T) {
	t.Setenv("POSTGRES_DSN", "postgres://user:private-password@example.invalid/db")
	data, err := os.ReadFile("../../configs/example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "invalid.yaml")
	data = bytes.Replace(data, []byte("metrics:"), []byte("  - name: invalid\nmetrics:"), 1)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	code := runCLI([]string{"run", "--config", path}, &stdout, &stderr)
	if code != 1 || stdout.Len() != 0 || !strings.Contains(stderr.String(), "connectors[1].source.type") ||
		strings.Contains(stderr.String(), "private-password") || strings.Contains(stderr.String(), "order-service") {
		t.Fatal("expected only the validation diagnostic for the second connector")
	}
}
