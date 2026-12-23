//go:build integration

package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

const fixtureOutboxTable = "public.outbox_events"

func openPublicationSession(t *testing.T) (*Connections, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	c, err := OpenSessions(ctx, getComposeDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("cdc_test_%d_%d", c.sql.PgConn().PID(), time.Now().UnixNano())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		defer c.CloseSessions(ctx)
		if _, err := c.sql.Exec(ctx, "RESET ROLE"); err != nil {
			t.Error(err)
			return
		}
		if _, err := c.sql.Exec(ctx, "DROP PUBLICATION IF EXISTS "+pgx.Identifier{name}.Sanitize()); err != nil {
			t.Error(err)
		}
	})
	return c, name
}

func TestPublicationCreateAndReuse(t *testing.T) {
	c, name := openPublicationSession(t)
	ctx := t.Context()
	if err := c.EnsurePublication(ctx, name, fixtureOutboxTable); err != nil {
		t.Fatal(err)
	}
	var oid uint32
	err := c.sql.QueryRow(ctx, `
		SELECT p.oid FROM pg_publication p JOIN pg_publication_tables t ON t.pubname=p.pubname
		WHERE p.pubname=$1 AND p.pubinsert AND NOT (p.pubupdate OR p.pubdelete OR p.pubtruncate)
		  AND t.schemaname='public' AND t.tablename='outbox_events' AND t.rowfilter IS NULL`, name).Scan(&oid)
	if err != nil {
		t.Fatal(err)
	}
	// A role with no DDL permissions must still be able to reuse it.
	if _, err := c.sql.Exec(ctx, "SET ROLE pg_read_all_data"); err != nil {
		t.Fatal(err)
	}
	if err := c.EnsurePublication(ctx, name, fixtureOutboxTable); err != nil {
		t.Fatal(err)
	}
	var same bool
	if err := c.sql.QueryRow(ctx, "SELECT oid=$2 FROM pg_publication WHERE pubname=$1", name, oid).Scan(&same); err != nil || !same {
		t.Fatalf("publication was replaced: %v", err)
	}
}

func TestPublicationRejectsIncompatibleScope(t *testing.T) {
	for _, tc := range []struct{ name, scope, ops string }{
		{"wrong table", "TABLE public.orders", "insert"},
		{"extra table", "TABLE public.outbox_events, public.orders", "insert"},
		{"schema", "TABLES IN SCHEMA public", "insert"},
		{"all tables", "ALL TABLES", "insert"},
		{"filter", "TABLE public.outbox_events WHERE (event_version > 1)", "insert"},
		{"columns", "TABLE public.outbox_events (id, payload)", "insert"},
		{"update", "TABLE public.outbox_events", "insert,update"},
		{"delete", "TABLE public.outbox_events", "delete"},
		{"truncate", "TABLE public.outbox_events", "insert,truncate"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, name := openPublicationSession(t)
			ctx := t.Context()
			stmt := "CREATE PUBLICATION " + pgx.Identifier{name}.Sanitize() + " FOR " + tc.scope + " WITH (publish = '" + tc.ops + "')"
			if _, err := c.sql.Exec(ctx, stmt); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if err := c.EnsurePublication(ctx, name, fixtureOutboxTable); !errors.Is(err, errIncompatiblePublication) {
					t.Fatalf("expected unchanged incompatible publication, got %v", err)
				}
			}
		})
	}
}

func TestPublicationCreateErrors(t *testing.T) {
	c, name := openPublicationSession(t)
	ctx := t.Context()
	if err := c.EnsurePublication(ctx, name, "public."+name); err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("expected missing table error, got %v", err)
	}
	if _, err := c.sql.Exec(ctx, "SET ROLE pg_read_all_data"); err != nil {
		t.Fatal(err)
	}
	if err := c.EnsurePublication(ctx, name, fixtureOutboxTable); err == nil || !strings.Contains(err.Error(), "42501") {
		t.Fatalf("expected insufficient privileges, got %v", err)
	}
	var exists bool
	if err := c.sql.QueryRow(ctx, "SELECT EXISTS (SELECT FROM pg_publication WHERE pubname=$1)", name).Scan(&exists); err != nil || exists {
		t.Fatalf("unexpected publication after failure: %v", err)
	}
}

func TestPublicationRollsBackImplicitPartitions(t *testing.T) {
	c, name := openPublicationSession(t)
	ctx := t.Context()
	table := pgx.Identifier{"public", name}.Sanitize()
	if _, err := c.sql.Exec(ctx, "CREATE TABLE "+table+" (id int) PARTITION BY RANGE (id)"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := c.sql.Exec(cleanup, "DROP TABLE "+table); err != nil {
			t.Error(err)
		}
	})
	if err := c.EnsurePublication(ctx, name, "public."+name); !errors.Is(err, errIncompatiblePublication) {
		t.Fatalf("expected partitioned parent to be rejected, got %v", err)
	}
	var exists bool
	if err := c.sql.QueryRow(ctx, "SELECT EXISTS (SELECT FROM pg_publication WHERE pubname=$1)", name).Scan(&exists); err != nil || exists {
		t.Fatalf("publication creation was not rolled back: %v", err)
	}
}
