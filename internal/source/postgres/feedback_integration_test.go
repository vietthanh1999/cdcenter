//go:build integration

package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/relay"
)

func TestHeldDeliveryBlocksSlotUntilAcknowledged(t *testing.T) {
	observer, slot := openSlotSession(t)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	t.Setenv("POSTGRES_DSN", getComposeDSN(t))
	cfg, err := config.LoadConfig("../../../configs/example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	connector := cfg.Connectors[0]
	connector.Source.Slot = slot
	start, err := observer.EnsureSlot(ctx, slot)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := observer.sql.Exec(context.Background(), "DELETE FROM public.outbox_events WHERE aggregate_id=$1", slot); err != nil {
			t.Error(err)
		}
	}()
	insertEvent := func(kind string) {
		t.Helper()
		_, err := observer.sql.Exec(ctx, `INSERT INTO public.outbox_events
 (id, aggregate_type, aggregate_id, event_type, event_version, payload)
 VALUES (gen_random_uuid(), 'order', $1, $2, 1, '{}')`, slot, kind)
		if err != nil {
			t.Fatal(err)
		}
	}
	// Each session registers batches with its own coordinator and leaves
	// acknowledgment to the test, like callbacks arriving after submission.
	openStream := func(from pglogrepl.LSN) (*relay.Coordinator, <-chan EventBatch, func()) {
		t.Helper()
		reader, err := OpenSessions(ctx, connector.Source.DSN)
		if err != nil {
			t.Fatal(err)
		}
		progress := checkpoint.StartSession(uint64(from))
		coordinator := relay.StartCoordinator(connector.Name, progress)
		batches := make(chan EventBatch, 10)
		streamCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			done <- reader.ReadEvents(streamCtx, connector.Source, connector.Outbox, TransactionLimits{MaxRows: 10, MaxBytes: 4096}, progress,
				func(_ context.Context, batch EventBatch) error {
					ref := relay.TransactionRef{Connector: connector.Name, XID: batch.XID, EndLSN: uint64(batch.EndLSN)}
					if err := coordinator.RegisterTransaction(ref, len(batch.Events)); err != nil {
						return err
					}
					batches <- batch
					return nil
				})
		}()
		return coordinator, batches, func() {
			t.Helper()
			stop()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Errorf("stream ended with %v", err)
			}
			reader.CloseSessions(context.Background())
		}
	}
	receiveBatch := func(batches <-chan EventBatch) EventBatch {
		t.Helper()
		select {
		case batch := <-batches:
			return batch
		case <-ctx.Done():
			t.Fatal("no batch received")
			return EventBatch{}
		}
	}
	applyBatchResults := func(c *relay.Coordinator, batch EventBatch) {
		t.Helper()
		ref := relay.TransactionRef{Connector: connector.Name, XID: batch.XID, EndLSN: uint64(batch.EndLSN)}
		for i := range batch.Events {
			if err := c.ApplyDeliveryResult(relay.DeliveryResult{Transaction: ref, Index: i}); err != nil {
				t.Fatal(err)
			}
		}
	}

	insertEvent("Held")
	insertEvent("Finished")
	coordinator, batches, stopStream := openStream(start)
	held, finished := receiveBatch(batches), receiveBatch(batches)
	applyBatchResults(coordinator, finished)
	// Two statuses after the acknowledgment prove that feedback ran and still
	// stayed behind the held transaction.
	waitForStatusReplies(t, ctx, observer, slot, 2)
	if got := readConfirmedLSN(t, ctx, observer, slot); got != start {
		t.Fatalf("slot moved to %s past held transaction ending at %s", got, held.EndLSN)
	}
	applyBatchResults(coordinator, held)
	waitForConfirmedLSN(t, ctx, observer, slot, finished.EndLSN)
	stopStream()
	waitForReleasedSlot(t, ctx, observer, slot)
	resumed := readConfirmedLSN(t, ctx, observer, slot)
	if resumed < finished.EndLSN {
		t.Fatalf("slot moved back to %s from %s", resumed, finished.EndLSN)
	}

	// A session from before the disconnect cannot be reused.
	stale, err := OpenSessions(ctx, connector.Source.DSN)
	if err != nil {
		t.Fatal(err)
	}
	defer stale.CloseSessions(context.Background())
	err = stale.ReadStream(ctx, slot, connector.Source.Publication, checkpoint.StartSession(uint64(start)), discardFrame)
	if !errors.Is(err, ErrStaleSession) {
		t.Fatalf("stale session: %v", err)
	}

	insertEvent("AfterReconnect")
	_, batches, stopStream = openStream(resumed)
	defer stopStream()
	if next := receiveBatch(batches); len(next.Events) != 1 || next.Events[0].EventType != "AfterReconnect" {
		t.Fatalf("confirmed events were replayed: %+v", next)
	}
}

func readConfirmedLSN(t *testing.T, ctx context.Context, c *Connections, slot string) pglogrepl.LSN {
	t.Helper()
	var text string
	if err := c.sql.QueryRow(ctx, "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=$1", slot).Scan(&text); err != nil {
		t.Fatal(err)
	}
	lsn, err := pglogrepl.ParseLSN(text)
	if err != nil {
		t.Fatal(err)
	}
	return lsn
}

// waitForConfirmedLSN waits until the slot reaches want. Keepalives can move an
// idle slot further, so callers check held transactions separately.
func waitForConfirmedLSN(t *testing.T, ctx context.Context, c *Connections, slot string, want pglogrepl.LSN) {
	t.Helper()
	for {
		got := readConfirmedLSN(t, ctx, c, slot)
		if got >= want {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// waitForStatusReplies counts distinct reply times recorded by the server.
func waitForStatusReplies(t *testing.T, ctx context.Context, c *Connections, slot string, count int) {
	t.Helper()
	var last time.Time
	for seen := -1; seen < count; { // The first observation can predate the call.
		var reply *time.Time
		err := c.sql.QueryRow(ctx, `SELECT r.reply_time FROM pg_replication_slots s
 JOIN pg_stat_replication r ON s.active_pid=r.pid WHERE s.slot_name=$1`, slot).Scan(&reply)
		if err != nil {
			t.Fatal(err)
		}
		if reply != nil && !reply.Equal(last) {
			last = *reply
			seen++
		}
		time.Sleep(20 * time.Millisecond)
	}
}
