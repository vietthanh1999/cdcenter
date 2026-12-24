//go:build integration

package postgres

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
)

func TestStreamCommittedOutbox(t *testing.T) {
	c, slot := openSlotSession(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	pub := "Order, team's " + slot
	if err := c.EnsurePublication(ctx, pub, fixtureOutboxTable); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := c.sql.Exec(context.Background(), "DROP PUBLICATION "+pgx.Identifier{pub}.Sanitize()); err != nil {
			t.Error(err)
		}
	}()
	start, err := c.EnsureSlot(ctx, slot)
	if err != nil {
		t.Fatal(err)
	}
	// Commit before connecting to prove the reader resumes at saved progress.
	_, err = c.sql.Exec(ctx, `INSERT INTO public.outbox_events
 (id, aggregate_type, aggregate_id, event_type, event_version, payload)
 VALUES (gen_random_uuid(), 'order', $1, 'OrderPaid', 1, '{}')`, slot)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := c.sql.Exec(context.Background(), "DELETE FROM public.outbox_events WHERE aggregate_id=$1", slot); err != nil {
			t.Error(err)
		}
	}()
	received := errors.New("received test insert")
	err = c.ReadStream(ctx, slot, pub, checkpoint.StartSession(uint64(start)), func(_ context.Context, frame pglogrepl.XLogData) error {
		if frame.WALData[0] == 'I' && bytes.Contains(frame.WALData, []byte(slot)) {
			return received
		}
		return nil
	})
	if !errors.Is(err, received) {
		t.Fatalf("expected committed insert, got %v", err)
	}
	checkReleasedSlot(t, c, slot, start)
}

func TestStreamIdleKeepaliveAndCancellation(t *testing.T) {
	observer, slot := openSlotSession(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	start, err := observer.EnsureSlot(ctx, slot)
	if err != nil {
		t.Fatal(err)
	}
	// Move the server WAL end past the confirmed position without publishing
	// an outbox insert. A reply using the server WAL end would be unsafe.
	if _, err := observer.sql.Exec(ctx, "SELECT pg_logical_emit_message(true, 'cdc_test', 'idle')"); err != nil {
		t.Fatal(err)
	}
	cfg, err := pgx.ParseConfig(getComposeDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	cfg.RuntimeParams["wal_sender_timeout"] = "2s"
	reader, err := connectSessions(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.CloseSessions(context.Background())
	streamCtx, stop := context.WithCancel(ctx)
	observed := make(chan error, 1)
	go func() {
		defer stop()
		observed <- waitForReply(streamCtx, observer, slot, start)
	}()
	err = reader.ReadStream(streamCtx, slot, "order_outbox_pub", checkpoint.StartSession(uint64(start)), func(context.Context, pglogrepl.XLogData) error {
		return errors.New("unexpected payload on idle stream")
	})
	stop()
	if replyErr := <-observed; replyErr != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("expected keepalive then cancellation, observation %v, reader %v", replyErr, err)
	}
	checkReleasedSlot(t, observer, slot, start)
}

// Observe an actual standby reply on the server instead of sleeping.
func waitForReply(ctx context.Context, c *Connections, slot string, start pglogrepl.LSN) error {
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
			var replied bool
			err := c.sql.QueryRow(ctx, `SELECT EXISTS (
    SELECT FROM pg_replication_slots s JOIN pg_stat_replication r ON s.active_pid=r.pid
    WHERE s.slot_name=$1 AND r.write_lsn=$2::pg_lsn AND r.flush_lsn=r.write_lsn
    AND r.replay_lsn=r.write_lsn)`, slot, start.String()).Scan(&replied)
			if err != nil || replied {
				return err
			}
		}
	}
}

func checkReleasedSlot(t *testing.T, c *Connections, slot string, start pglogrepl.LSN) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	for {
		var active bool
		if err := c.sql.QueryRow(ctx, "SELECT active FROM pg_replication_slots WHERE slot_name=$1", slot).Scan(&active); err != nil {
			t.Fatal(err)
		}
		if !active {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got, err := c.ReadSlotPosition(ctx, slot); err != nil || got != start {
		t.Fatalf("slot moved from %s to %s, error %v", start, got, err)
	}
}
