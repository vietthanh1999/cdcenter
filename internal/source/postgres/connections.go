// Package postgres manages PostgreSQL sessions for one outbox connector.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Connections owns independent SQL and logical replication sessions.
// Stop using both sessions before calling Close.
type Connections struct {
	sql         *pgx.Conn
	replication *pgconn.PgConn
}

// Open establishes both sessions or closes any session opened during startup.
// The caller owns the returned connections even after ctx is canceled.
func Open(ctx context.Context, dsn string) (*Connections, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(dsn) == "" {
		return nil, errors.New("postgres: empty DSN")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("postgres: invalid DSN")
	}
	return connect(ctx, cfg)
}

func connect(ctx context.Context, cfg *pgx.ConnConfig) (*Connections, error) {
	// The adapter owns the connection mode, even when the DSN sets one.
	delete(cfg.RuntimeParams, "replication")
	repl := cfg.Config.Copy()
	repl.RuntimeParams["replication"] = "database"

	sql, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, connectError(ctx, "SQL", err)
	}
	stream, err := pgconn.ConnectConfig(ctx, repl)
	if err != nil {
		// Cancellation during the second dial must not prevent cleanup.
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		failure := connectError(ctx, "replication", err)
		if sql.Close(cleanup) != nil {
			return nil, errors.Join(failure, errors.New("postgres: SQL cleanup failed"))
		}
		return nil, failure
	}
	return &Connections{sql: sql, replication: stream}, nil
}

// Driver errors may contain credentials or user-provided connection parameters.
// Preserve cancellation and SQLSTATE without exposing the original error.
func connectError(ctx context.Context, session string, cause error) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("postgres: %s connection: %w", session, err)
	}
	var pgErr *pgconn.PgError
	if errors.As(cause, &pgErr) {
		return fmt.Errorf("postgres: %s connection failed (SQLSTATE %s)", session, pgErr.Code)
	}
	return fmt.Errorf("postgres: %s connection failed", session)
}

// Close attempts both closes even if the first fails. Repeated calls are safe.
func (c *Connections) Close(ctx context.Context) error {
	var errs []error
	if c.replication.Close(ctx) != nil {
		errs = append(errs, errors.New("postgres: failed to close replication session"))
	}
	if c.sql.Close(ctx) != nil {
		errs = append(errs, errors.New("postgres: failed to close SQL session"))
	}
	return errors.Join(errs...)
}
