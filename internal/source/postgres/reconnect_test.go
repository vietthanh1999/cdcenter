package postgres

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/relay"
)

func TestConnectionLossClassification(t *testing.T) {
	for _, tc := range []struct {
		cause     error
		transient bool
	}{
		{io.ErrUnexpectedEOF, true},
		{&net.OpError{Op: "dial", Err: errors.New("refused")}, true},
		{&pgconn.PgError{Code: "57P01"}, true},
		{&pgconn.PgError{Code: "57P03"}, true},
		{&pgconn.PgError{Code: "08006"}, true},
		{&pgconn.PgError{Code: "53300"}, true},
		{&pgconn.PgError{Code: "55006"}, true},
		{&pgconn.PgError{Code: "28P01"}, false}, // Wrong password.
		{&pgconn.PgError{Code: "3D000"}, false}, // Missing database.
		{&pgconn.PgError{Code: "42704"}, false}, // Missing slot.
		{&pgconn.PgError{Code: "58P01"}, false}, // Removed WAL.
		{&tls.CertificateVerificationError{Err: errors.New("untrusted")}, false},
	} {
		for _, err := range []error{
			formatConnectionError(t.Context(), "SQL", tc.cause),
			formatSlotError(t.Context(), "inspect", tc.cause),
			formatStreamError(t.Context(), "receive", tc.cause),
		} {
			if errors.Is(err, ErrTransient) != tc.transient {
				t.Errorf("%v: got %v, want transient %t", tc.cause, err, tc.transient)
			}
		}
	}
}

func TestUnreachableServerRetriesConnection(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var causes []error
	policy := relay.RetryPolicy{InitialDelay: time.Millisecond, MaxDelay: 4 * time.Millisecond, OnRetry: func(cause error, _ time.Duration) {
		if causes = append(causes, cause); len(causes) == 3 {
			cancel()
		}
	}}
	source := config.Source{DSN: "postgres://user:private-value@" + addr + "/db?sslmode=disable", Slot: "slot", Publication: "pub", Table: "public.events"}
	err = RunEventStream(ctx, source, config.Outbox{}, TransactionLimits{MaxRows: 1, MaxBytes: 1}, policy, func(*checkpoint.Manager) EventHandler {
		t.Error("started a session without a connection")
		return nil
	})
	if !errors.Is(err, context.Canceled) || len(causes) != 3 {
		t.Fatalf("error %v after %d retries", err, len(causes))
	}
	for _, cause := range causes {
		if !errors.Is(cause, ErrTransient) || strings.Contains(cause.Error(), "private-value") {
			t.Fatalf("unexpected cause %v", cause)
		}
	}
}
