// Package cli implements the CDCenter command-line interface.
package cli

import (
	"log/slog"

	"github.com/spf13/cobra"
)

// NewRootCommand returns a fresh command tree for one invocation.
func NewRootCommand(logger *slog.Logger) *cobra.Command {
	run := newRunCommand(logger)
	root := &cobra.Command{
		Use:           "cdc",
		Short:         "CDCenter transactional outbox relay for PostgreSQL and Kafka",
		Example:       run.Example,
		SilenceErrors: true,
		SilenceUsage:  true,
	}
	root.AddCommand(run)
	return root
}
