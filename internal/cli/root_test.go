package cli_test

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/vietthanh1999/cdconnector/internal/cli"
)

func TestHelp(t *testing.T) {
	for _, args := range [][]string{{}, {"--help"}, {"run", "--help"}} {
		t.Run("cdc "+strings.Join(args, " "), func(t *testing.T) {
			var out bytes.Buffer
			cmd := cli.BuildRootCommand(slog.New(slog.DiscardHandler))
			cmd.SetArgs(args)
			cmd.SetOut(&out)
			if err := cmd.Execute(); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(out.String(), "cdc run --config config.yaml") {
				t.Fatalf("missing run example in help:\n%s", out.String())
			}
		})
	}
}
