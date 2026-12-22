package cli_test

import (
	"bytes"
	"strings"
	"testing"

	"github.com/vietthanh1999/cdcenter/internal/cli"
)

func TestRun(t *testing.T) {
	var out bytes.Buffer
	if err := cli.Run(&out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "CDCenter") {
		t.Fatalf("expected output to identify CDCenter, got %q", out.String())
	}
}
