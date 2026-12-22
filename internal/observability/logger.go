// Package observability owns the process logging format.
package observability

import (
	"io"
	"log/slog"
)

// NewLogger writes one JSON object per log record without changing global state.
func NewLogger(w io.Writer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, nil))
}
