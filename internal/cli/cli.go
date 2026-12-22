// Package cli implements the CDCenter command-line interface.
package cli

import (
	"fmt"
	"io"
)

// Run reports the current capabilities of the development build.
func Run(out io.Writer) error {
	_, err := fmt.Fprintln(out, "CDCenter development build. Change streaming is not available yet.")
	return err
}
