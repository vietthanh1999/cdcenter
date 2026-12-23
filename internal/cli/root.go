// Package cli implements the CDConnector command-line interface.
package cli

import (
	"log/slog"

	"github.com/spf13/cobra"
)

// BuildRootCommand returns a fresh command tree for one invocation.
func BuildRootCommand(logger *slog.Logger) *cobra.Command {
	run := buildRunCommand(logger)
	root := &cobra.Command{
		Use:           "cdc",
		Short:         "CDConnector transactional outbox relay for PostgreSQL and Kafka",
		Example:       run.Example,
		SilenceErrors: true,
		SilenceUsage:  true,
	}
	root.AddCommand(run)
	return root
}
