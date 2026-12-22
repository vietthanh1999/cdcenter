// Package cli implements the CDCenter command-line interface.
package cli

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/spf13/cobra"

	"github.com/vietthanh1999/cdcenter/internal/config"
)

// NewRootCommand returns a fresh command tree for one invocation.
func NewRootCommand() *cobra.Command {
	const example = "  cdc run --config config.yaml"
	root := &cobra.Command{
		Use:           "cdc",
		Short:         "CDCenter transactional outbox relay for PostgreSQL and Kafka",
		Example:       example,
		SilenceErrors: true,
		SilenceUsage:  true,
	}

	var configPath string
	run := &cobra.Command{
		Use:     "run --config <path>",
		Short:   "Load and validate an outbox configuration (development build)",
		Example: example,
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if strings.TrimSpace(configPath) == "" {
				return errors.New("--config requires a non-empty file path")
			}
			cfg, err := config.Load(configPath)
			if err != nil {
				return err
			}
			if err := cfg.Validate(); err != nil {
				return fmt.Errorf("invalid configuration: %w", err)
			}
			logger := slog.New(slog.NewJSONHandler(cmd.ErrOrStderr(), nil)).With("component", "config")
			for _, connector := range cfg.Connectors {
				// Only pass the public name. The full connector includes credentials.
				logger.Info("Connector configuration validated", "connector", connector.Name)
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "Configuration validated. Connectors: %d. Streaming is not available yet.\n", len(cfg.Connectors))
			return err
		},
	}
	run.Flags().StringVar(&configPath, "config", "", "Path to the YAML configuration file (required)")
	if err := run.MarkFlagRequired("config"); err != nil {
		panic(err) // The flag is registered immediately above.
	}
	root.AddCommand(run)
	return root
}
