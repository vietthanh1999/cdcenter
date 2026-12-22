// Command cdc is the entry point for CDCenter.
package main

import (
	"fmt"
	"os"

	"github.com/vietthanh1999/cdcenter/internal/cli"
)

func main() {
	if err := cli.Run(os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
