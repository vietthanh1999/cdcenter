package postgres

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestOpenInvalidDSN(t *testing.T) {
	for _, dsn := range []string{" ", "postgres://user:private-value@localhost:bad/db", "password=private-value invalid"} {
		c, err := OpenSessions(t.Context(), dsn)
		if c != nil || err == nil || !strings.Contains(err.Error(), "DSN") || strings.Contains(err.Error(), "private-value") {
			t.Fatal("expected a sanitized DSN error and no connections")
		}
	}
}

func TestCanceledConnection(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if c, err := OpenSessions(ctx, "invalid"); c != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	ctx, cancel = context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	if c, err := OpenSessions(ctx, "invalid"); c != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded, got %v", err)
	}
}

func TestConnectErrorRedactsDriverDetails(t *testing.T) {
	driverErr := &pgconn.PgError{Code: "28P01", Message: "synthetic-secret"}
	err := formatConnectionError(t.Context(), "SQL", driverErr)
	if !strings.Contains(err.Error(), "28P01") || strings.Contains(err.Error(), driverErr.Message) || errors.Is(err, driverErr) {
		t.Fatal("only the SQLSTATE and connection stage should be retained")
	}
}
