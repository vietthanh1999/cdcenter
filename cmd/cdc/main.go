// Command cdc is the entry point for CDConnector.
package main

import (
	"fmt"
	"io"
	"os"

	"github.com/vietthanh1999/cdconnector/internal/cli"
	"github.com/vietthanh1999/cdconnector/internal/observability"
)

func main() {
	os.Exit(runCLI(os.Args[1:], os.Stdout, os.Stderr))
}

func runCLI(args []string, stdout, stderr io.Writer) int {
	cmd := cli.BuildRootCommand(observability.CreateLogger(stderr))
	cmd.SetArgs(args)
	cmd.SetOut(stdout)
	cmd.SetErr(stderr)
	if err := cmd.Execute(); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}
