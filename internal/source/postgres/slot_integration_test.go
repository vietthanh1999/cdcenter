//go:build integration

package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
)

func openSlotSession(t *testing.T) (*Connections, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	c, err := OpenSessions(ctx, getComposeDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("cdc10_test_%d_%d", c.sql.PgConn().PID(), time.Now().UnixNano())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		defer c.CloseSessions(ctx)
		_, err := c.sql.Exec(ctx, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=$1", name)
		if err != nil {
			t.Error(err)
		}
	})
	return c, name
}

func TestSlotReopenPreservesProgress(t *testing.T) {
	c, name := openSlotSession(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	if _, err := c.ReadSlotPosition(ctx, name); !errors.Is(err, ErrSlotMissing) {
		t.Fatalf("expected missing slot, got %v", err)
	}
	start, err := c.EnsureSlot(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate previously acknowledged WAL, then generate more WAL so
	// replacing the slot at the current position would fail the assertion.
	const emit = "SELECT pg_logical_emit_message(true, 'cdc_test', 'progress')"
	if _, err := c.sql.Exec(ctx, emit); err != nil {
		t.Fatal(err)
	}
	var saved string
	if err := c.sql.QueryRow(ctx, "SELECT end_lsn::text FROM pg_replication_slot_advance($1, pg_current_wal_flush_lsn())", name).Scan(&saved); err != nil {
		t.Fatal(err)
	}
	if _, err := c.sql.Exec(ctx, emit); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenSessions(ctx, getComposeDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.CloseSessions(ctx)
	got, err := reopened.EnsureSlot(ctx, name)
	if err != nil || got <= start || got.String() != saved {
		t.Fatalf("start %s, saved %s, reopened %s, error %v", start, saved, got, err)
	}
}

func TestSlotRejectsPhysical(t *testing.T) {
	c, name := openSlotSession(t)
	ctx := t.Context()
	if _, err := c.sql.Exec(ctx, "SELECT pg_create_physical_replication_slot($1)", name); err != nil {
		t.Fatal(err)
	}
	if _, err := c.EnsureSlot(ctx, name); err == nil || !strings.Contains(err.Error(), "logical") {
		t.Fatalf("expected physical slot rejection, got %v", err)
	}
	var kind string
	if err := c.sql.QueryRow(ctx, "SELECT slot_type FROM pg_replication_slots WHERE slot_name=$1", name).Scan(&kind); err != nil || kind != "physical" {
		t.Fatalf("original slot changed: %q, %v", kind, err)
	}
}

func TestSlotRejectsActiveConsumer(t *testing.T) {
	c, name := openSlotSession(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	start, err := c.EnsureSlot(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	// Closing the client can precede the server releasing its slot.
	defer func() {
		if err := c.replication.Close(ctx); err != nil {
			t.Error(err)
		}
		for {
			var active bool
			if err := c.sql.QueryRow(ctx, "SELECT active FROM pg_replication_slots WHERE slot_name=$1", name).Scan(&active); err != nil {
				t.Error(err)
				return
			}
			if !active {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	err = pglogrepl.StartReplication(ctx, c.replication, name, start, pglogrepl.StartReplicationOptions{
		PluginArgs: []string{"proto_version '1'", "publication_names 'order_outbox_pub'"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.EnsureSlot(ctx, name); err == nil || !strings.Contains(err.Error(), "active") {
		t.Fatalf("expected active slot rejection, got %v", err)
	}
}
