// Package cli implements the CDCenter command-line interface.
package cli

import (
	"errors"
	"fmt"
	"strings"

	"github.com/spf13/cobra"
)

// NewRootCommand returns a fresh command tree for one invocation.
func NewRootCommand() *cobra.Command {
	const example = "  cdc run --config config.yaml"
	root := &cobra.Command{
		Use:           "cdc",
		Short:         "CDCenter streams PostgreSQL changes to Kafka",
		Example:       example,
		SilenceErrors: true,
		SilenceUsage:  true,
	}

	var configPath string
	run := &cobra.Command{
		Use:     "run --config <path>",
		Short:   "Select a CDCenter configuration file (development build)",
		Example: example,
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if strings.TrimSpace(configPath) == "" {
				return errors.New("--config requires a non-empty file path")
			}
			_, err := fmt.Fprintf(cmd.OutOrStdout(), "Selected %q. Configuration loading and streaming are not available yet.\n", configPath)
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
