//go:build integration

package capture_test

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	pgcontainer "github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/source/postgres"
)

func TestCommittedOutboxCapture(t *testing.T) {
	connector, batches := captureHistory(t, true)
	checkSinkDelivery(t, connector.Name, batches[0])
}

func captureHistory(t *testing.T, includeReceipt bool) (config.Connector, []postgres.EventBatch) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	db, err := pgcontainer.Run(ctx, "postgres:17-alpine",
		pgcontainer.WithPassword(rand.Text()),
		pgcontainer.WithInitScripts("../../dev/postgres/init.sql"),
		testcontainers.WithCmd("postgres", "-c", "wal_level=logical"),
		pgcontainer.BasicWaitStrategies(),
	)
	testcontainers.CleanupContainer(t, db)
	if err != nil {
		t.Fatal(err)
	}
	dsn, err := db.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("POSTGRES_DSN", dsn)
	cfg, err := config.LoadConfig("../../configs/example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	connector := cfg.Connectors[0]
	source := connector.Source

	reader, err := postgres.OpenSessions(ctx, source.DSN)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.CloseSessions(context.Background())
	if err := reader.EnsurePublication(ctx, source.Publication, source.Table); err != nil {
		t.Fatal(err)
	}
	start, err := reader.EnsureSlot(ctx, source.Slot)
	if err != nil {
		t.Fatal(err)
	}
	writer, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close(context.Background())
	paidID := writeHistory(t, ctx, writer, includeReceipt)
	expected := 1
	if includeReceipt {
		expected++
	}

	// A final committed event proves the reader crossed the cleanup transaction.
	// A timeout alone cannot prove that earlier operations produced no events.
	reachedMarker := errors.New("capture marker received")
	var batches []postgres.EventBatch
	streamCtx, stop := context.WithTimeout(ctx, 20*time.Second)
	defer stop()
	err = reader.ReadEvents(streamCtx, source, connector.Outbox, postgres.TransactionLimits{MaxRows: 10, MaxBytes: 65536}, checkpoint.StartSession(uint64(start)),
		func(_ context.Context, batch postgres.EventBatch) error {
			batches = append(batches, batch)
			for _, event := range batch.Events {
				if event.ID == markerID {
					return reachedMarker
				}
			}
			return nil
		})
	if !errors.Is(err, reachedMarker) {
		t.Fatalf("reading through marker: %v", err)
	}
	if len(batches) != 2 || len(batches[0].Events) != expected || len(batches[1].Events) != 1 {
		t.Fatalf("expected one payment transaction followed by the marker, got %+v", batches)
	}
	first, last := batches[0], batches[1]
	if first.XID == last.XID || first.EndLSN <= start || last.EndLSN <= first.EndLSN {
		t.Fatal("unexpected transaction boundaries")
	}
	paid := first.Events[0]
	if paid.ID != paidID || paid.EventType != "OrderPaid" || paid.AggregateID != "1001" || paid.Headers["correlation_id"] != "checkout-42" ||
		last.Events[0].ID != markerID {
		t.Fatalf("unexpected event identity or order: %+v", batches)
	}

	if includeReceipt && (first.Events[1].ID != receiptID || first.Events[1].EventType != "ReceiptIssued") {
		t.Fatal("missing committed receipt")
	}
	var confirmed string
	if err := writer.QueryRow(ctx, "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=$1", source.Slot).Scan(&confirmed); err != nil {
		t.Fatal(err)
	}
	if confirmed != start.String() {
		t.Fatalf("capture advanced slot from %s to %s", start, confirmed)
	}
	return connector, batches
}

const (
	receiptID = "00000000-0000-4000-8000-000000000002"
	markerID  = "00000000-0000-4000-8000-000000000003"
)

// Write the complete history before reading. Even rows removed by retention
// must be captured from WAL if their insert committed after slot creation.
func writeHistory(t *testing.T, ctx context.Context, conn *pgx.Conn, includeReceipt bool) string {
	t.Helper()
	pay, err := os.ReadFile("../../examples/sql/pay-order.sql")
	if err != nil {
		t.Fatal(err)
	}
	rolledBack, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tag, err := rolledBack.Exec(ctx, string(pay))
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("rollback fixture: %v, %v", tag, err)
	}
	if err := rolledBack.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	const insert = `INSERT INTO public.outbox_events
  (id, aggregate_type, aggregate_id, event_type, event_version, payload)
  VALUES ($1, 'order', '1001', $2, 1, '{"order_id":1001}')`
	var paidID string
	err = pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, string(pay)); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, "SELECT id::text FROM public.outbox_events WHERE event_type='OrderPaid'").Scan(&paidID); err != nil {
			return err
		}
		if !includeReceipt {
			return nil
		}
		_, err := tx.Exec(ctx, insert, receiptID, "ReceiptIssued")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	tag, err = conn.Exec(ctx, "UPDATE public.orders SET status='ARCHIVED' WHERE id=1001 AND status='PAID'")
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("business-only write: %v, %v", tag, err)
	}
	tag, err = conn.Exec(ctx, "DELETE FROM public.outbox_events WHERE aggregate_id='1001'")
	expected := int64(1)
	if includeReceipt {
		expected++
	}
	if err != nil || tag.RowsAffected() != expected {
		t.Fatalf("cleanup: %v, %v", tag, err)
	}
	if _, err := conn.Exec(ctx, insert, markerID, "CaptureMarker"); err != nil {
		t.Fatal(err)
	}
	return paidID
}
