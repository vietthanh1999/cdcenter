package cli

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/spf13/cobra"

	"github.com/vietthanh1999/cdconnector/internal/app"
)

func buildRunCommand(logger *slog.Logger) *cobra.Command {
	var configPath string
	cmd := &cobra.Command{
		Use:     "run --config <path>",
		Short:   "Load and validate an outbox configuration (development build)",
		Example: "  cdc run --config config.yaml",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if strings.TrimSpace(configPath) == "" {
				return errors.New("--config requires a non-empty file path")
			}
			count, err := app.CheckConfig(configPath, logger)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "Configuration validated. Connectors: %d. Streaming is not available yet.\n", count)
			return err
		},
	}
	cmd.Flags().StringVar(&configPath, "config", "", "Path to the YAML configuration file (required)")
	if err := cmd.MarkFlagRequired("config"); err != nil {
		panic(err) // The flag is registered immediately above.
	}
	return cmd
}
