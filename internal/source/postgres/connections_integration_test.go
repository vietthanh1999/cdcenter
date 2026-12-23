//go:build integration

package postgres

import (
	"context"
	"errors"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func getComposeDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("CDC_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Fatal("set CDC_TEST_POSTGRES_DSN or run make postgres-check")
	}
	return dsn
}

func TestIntegrationSessions(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	c, err := OpenSessions(ctx, getComposeDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseSessions(ctx)

	var db string
	if err := c.sql.QueryRow(ctx, "SELECT current_database()").Scan(&db); err != nil {
		t.Fatal(err)
	}
	if c.sql.PgConn().PID() == c.replication.PID() {
		t.Fatal("expected independent server sessions")
	}
	results, err := c.replication.Exec(ctx, "IDENTIFY_SYSTEM").ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || len(results[0].Rows) != 1 || len(results[0].Rows[0]) != 4 || string(results[0].Rows[0][3]) != db {
		t.Fatal("expected logical replication on the SQL database")
	}
	if err := c.CloseSessions(ctx); err != nil {
		t.Fatal(err)
	}
	if !c.sql.IsClosed() || !c.replication.IsClosed() {
		t.Fatal("both sessions must close")
	}
	if err := c.CloseSessions(ctx); err != nil {
		t.Fatalf("repeated close: %v", err)
	}
}

func TestIntegrationPartialFailure(t *testing.T) {
	for _, mode := range []string{"failure", "cancellation"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			cfg, err := pgx.ParseConfig(getComposeDSN(t))
			if err != nil {
				t.Fatal("invalid test DSN")
			}
			// Open SQL against the real server. Interrupt only the second dial.
			dial := cfg.DialFunc
			var first net.Conn
			cfg.DialFunc = func(dialCtx context.Context, network, addr string) (net.Conn, error) {
				if first == nil {
					conn, err := dial(dialCtx, network, addr)
					first = conn
					return conn, err
				}
				if mode == "cancellation" {
					cancel()
					return nil, dialCtx.Err()
				}
				return nil, errors.New("synthetic-secret")
			}
			c, err := connectSessions(ctx, cfg)
			if first == nil || c != nil || err == nil || !strings.Contains(err.Error(), "replication") || strings.Contains(err.Error(), "synthetic-secret") {
				t.Fatal("expected a sanitized replication error after opening SQL")
			}
			if mode == "cancellation" && !errors.Is(err, context.Canceled) {
				t.Fatalf("expected canceled context, got %v", err)
			}
			if !errors.Is(first.SetDeadline(time.Now()), net.ErrClosed) {
				t.Fatal("SQL socket left open after replication startup failure")
			}
		})
	}
}
