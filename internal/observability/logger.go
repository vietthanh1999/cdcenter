// Package observability owns the process logging format.
package observability

import (
	"io"
	"log/slog"
)

// CreateLogger writes one JSON object per log record without changing global state.
func CreateLogger(w io.Writer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, nil))
}
