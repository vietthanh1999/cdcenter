package postgres

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/relay"
)

var (
	// ErrTransient marks a lost or unavailable connection. Opening new sessions
	// can succeed without operator action.
	ErrTransient = errors.New("temporary connection failure")

	// ErrSlotAdvanced means another consumer moved the slot past the events this
	// connector acknowledged, so some of them may never have been delivered.
	ErrSlotAdvanced = errors.New("postgres: slot advanced beyond acknowledged progress, reconcile history before resuming")
)

// setupTimeout bounds each connection attempt and each stream start.
const setupTimeout = 30 * time.Second

// EventHandler processes one committed batch. Its context ends with the session.
type EventHandler func(context.Context, EventBatch) error

// RunEventStream reads events across connection losses until ctx ends or a
// failure needs an operator. Every connection validates the existing publication
// and slot, then resumes at the slot's confirmed position. It never creates either.
//
// startSession runs once per connection with a new checkpoint session. Create the
// ACK coordinator there, so late results from an old connection cannot reach the
// new session. Handler errors are returned without a retry.
func RunEventStream(ctx context.Context, source config.Source, fields config.Outbox, limits TransactionLimits, policy relay.RetryPolicy, startSession func(*checkpoint.Manager) EventHandler) error {
	if startSession == nil {
		return errors.New("postgres: missing session handler")
	}
	backoff, err := relay.BuildBackoff(policy)
	if err != nil {
		return err
	}
	var previous *checkpoint.Manager
	for {
		result := runSession(ctx, source, fields, limits, previous, startSession)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if result.permanent || !errors.Is(result.err, ErrTransient) {
			return result.err
		}
		if result.progress != nil {
			previous = result.progress
		}
		if result.streamed >= policy.MaxDelay {
			backoff.ResetBackoff()
		}
		if err := backoff.WaitBackoff(ctx, result.err); err != nil {
			return err
		}
	}
}

// sessionResult describes why one connection ended. Progress is nil if streaming
// never started.
type sessionResult struct {
	progress  *checkpoint.Manager
	streamed  time.Duration
	err       error
	permanent bool
}

// runSession owns one pair of connections.
func runSession(ctx context.Context, source config.Source, fields config.Outbox, limits TransactionLimits, previous *checkpoint.Manager, startSession func(*checkpoint.Manager) EventHandler) sessionResult {
	setup, cancelSetup := context.WithTimeout(ctx, setupTimeout)
	defer cancelSetup()
	c, err := OpenSessions(setup, source.DSN)
	if err != nil {
		return sessionResult{err: formatSetupError(ctx, err)}
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = c.CloseSessions(cleanup)
	}()
	if err := c.ValidatePublication(setup, source.Publication, source.Table); err != nil {
		return sessionResult{err: formatSetupError(ctx, err)}
	}
	confirmed, err := c.ReadSlotPosition(setup, source.Slot)
	if err != nil {
		return sessionResult{err: formatSetupError(ctx, err)}
	}
	if previous != nil && confirmed > pglogrepl.LSN(previous.ReadProgress().CandidateLSN) {
		return sessionResult{err: ErrSlotAdvanced}
	}

	session, endSession := context.WithCancel(ctx)
	defer endSession()
	progress := checkpoint.StartSession(uint64(confirmed))
	handle := startSession(progress)
	if handle == nil {
		return sessionResult{err: errors.New("postgres: missing event handler")}
	}
	var handlerErr error
	started := time.Now()
	err = c.ReadEvents(session, source, fields, limits, progress, func(ctx context.Context, batch EventBatch) error {
		handlerErr = handle(ctx, batch)
		return handlerErr
	})
	return sessionResult{progress: progress, streamed: time.Since(started), err: err, permanent: handlerErr != nil}
}

// formatConnectionLoss adds ErrTransient when the driver's cause can clear without
// operator action. The caller's message stays free of driver details.
func formatConnectionLoss(message, cause error) error {
	if !isConnectionLoss(cause) {
		return message
	}
	return fmt.Errorf("%w (%w)", message, ErrTransient)
}

func isConnectionLoss(cause error) bool {
	var pgErr *pgconn.PgError
	if errors.As(cause, &pgErr) {
		switch pgErr.Code {
		case "57P01", "57P02", "57P03", // Shutdown, crash recovery and startup.
			"53300", // No free connection.
			"55006": // The slot is still held by the previous session.
			return true
		}
		return strings.HasPrefix(pgErr.Code, "08")
	}
	// Without a server response the connection itself failed, except when the
	// server presented a certificate that the DSN does not trust.
	var certificateErr *tls.CertificateVerificationError
	return !errors.As(cause, &certificateErr)
}

// formatSetupError separates an expired attempt from the caller's own deadline.
func formatSetupError(ctx context.Context, err error) error {
	if ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("postgres: connection setup timed out (%w)", ErrTransient)
	}
	return err
}
