//go:build integration

package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
	"github.com/vietthanh1999/cdconnector/internal/config"
)

func TestTransactionReplayAfterInterruption(t *testing.T) {
	observer, slot := openSlotSession(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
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
	var xid uint32
	err = observer.sql.QueryRow(ctx, `WITH inserted AS (
   INSERT INTO public.outbox_events
     (id, aggregate_type, aggregate_id, event_type, event_version, payload)
   VALUES (gen_random_uuid(), 'order', $1, 'OrderPaid', 1, '{}'),
          (gen_random_uuid(), 'order', $1, 'OrderShipped', 1, '{}')
   RETURNING xmin
 ) SELECT xmin::text::bigint FROM inserted LIMIT 1`, slot).Scan(&xid)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := observer.sql.Exec(context.Background(), "DELETE FROM public.outbox_events WHERE aggregate_id=$1", slot); err != nil {
			t.Error(err)
		}
	}()
	var batches []Transaction
	done := errors.New("test batch received")
	readBatches := func(maxRows int) error {
		reader, err := OpenSessions(ctx, connector.Source.DSN)
		if err != nil {
			t.Fatal(err)
		}
		defer reader.CloseSessions(context.Background())
		return reader.ReadTransactions(ctx, connector.Source, connector.Outbox, TransactionLimits{MaxRows: maxRows, MaxBytes: 4096}, checkpoint.StartSession(uint64(start)), func(_ context.Context, tx Transaction) error {
			batches = append(batches, tx)
			return done
		})
	}
	// Interrupt after the first row is buffered. No prefix may escape.
	if err := readBatches(1); !errors.Is(err, ErrTransactionLimit) || len(batches) != 0 {
		t.Fatalf("received %d batches, error %v", len(batches), err)
	}
	checkReleasedSlot(t, observer, slot, start)
	if err := readBatches(2); !errors.Is(err, done) || len(batches) != 1 {
		t.Fatalf("received %d batches, error %v", len(batches), err)
	}
	tx := batches[0]
	if tx.XID != xid || tx.EndLSN <= start || tx.CommitTime.IsZero() || len(tx.Rows) != 2 ||
		string(tx.Rows[0].EventType) != "OrderPaid" || string(tx.Rows[1].EventType) != "OrderShipped" {
		t.Fatalf("unexpected replay: %+v", tx)
	}
	checkReleasedSlot(t, observer, slot, start)
}
