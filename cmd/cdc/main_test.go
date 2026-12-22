package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestExitStatus(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		code int
		want string
	}{
		{"help", []string{"run", "--help"}, 0, "cdc run --config config.yaml"},
		{"valid path", []string{"run", "--config", "my config.yaml"}, 0, "my config.yaml"},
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
			if code != tc.code || !strings.Contains(output, tc.want) || other != "" {
				t.Fatalf("exit %d, stdout %q, stderr %q", code, stdout.String(), stderr.String())
			}
		})
	}
}
