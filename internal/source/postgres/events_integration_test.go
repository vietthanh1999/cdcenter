//go:build integration

package postgres

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/outbox"
	"github.com/vietthanh1999/cdconnector/internal/routing"
)

func TestReadEventsMappings(t *testing.T) {
	standard := readPaidEvent(t, false)
	custom := readPaidEvent(t, true)
	if !reflect.DeepEqual(standard, custom) {
		t.Fatalf("standard %+v, custom %+v", standard, custom)
	}
	key, err := routing.ResolveKey(custom.AggregateID)
	if err != nil || string(key) != " ĐH-001001 " {
		t.Fatalf("custom aggregate key = %q, %v", key, err)
	}
	if custom.ID != "b4a87327-647f-4a74-bfc1-8cb24f90fb24" || custom.EventType != "OrderPaid" ||
		custom.OccurredAt.Format(time.RFC3339) != "2026-12-22T16:26:00Z" || custom.Headers["correlation_id"] != "checkout-42" {
		t.Fatalf("unexpected event %+v", custom)
	}
}

func readPaidEvent(t *testing.T, custom bool) outbox.Event {
	t.Helper()
	c, slot := openSlotSession(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	t.Setenv("POSTGRES_DSN", getComposeDSN(t))
	cfg, err := config.LoadConfig("../../../configs/example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	fields := cfg.Connectors[0].Outbox
	table := pgx.Identifier{"public", slot}.Sanitize()
	source := config.Source{Slot: slot, Publication: slot, Table: "public." + slot}
	executeSQL := func(statement string) {
		t.Helper()
		if _, err := c.sql.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	executeSQL("CREATE TABLE " + table + " (LIKE public.outbox_events)")
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		for _, stmt := range []string{"DROP PUBLICATION IF EXISTS " + pgx.Identifier{slot}.Sanitize(), "DROP TABLE " + table} {
			if _, err := c.sql.Exec(cleanup, stmt); err != nil {
				t.Error(err)
			}
		}
	}()
	if custom {
		for _, column := range []*string{&fields.ID, &fields.AggregateType, &fields.AggregateID, &fields.EventType, &fields.EventVersion, &fields.Payload, &fields.Headers, &fields.Timestamp} {
			renamed := "custom_" + *column
			executeSQL("ALTER TABLE " + table + " RENAME COLUMN " + pgx.Identifier{*column}.Sanitize() + " TO " + pgx.Identifier{renamed}.Sanitize())
			*column = renamed
		}
	}
	if err := c.EnsurePublication(ctx, slot, source.Table); err != nil {
		t.Fatal(err)
	}
	start, err := c.EnsureSlot(ctx, slot)
	if err != nil {
		t.Fatal(err)
	}
	insert := "INSERT INTO " + table + " VALUES "
	const paid = `('b4a87327-647f-4a74-bfc1-8cb24f90fb24','order',' ĐH-001001 ','OrderPaid',1,
 '{"order_id":1001}','{"correlation_id":"checkout-42"}','2026-12-22 23:26:00+07')`
	executeSQL(insert + paid)
	// JSON null is syntactically valid in PostgreSQL but not an event payload.
	executeSQL(insert + paid + `, (gen_random_uuid(),'order','1002','OrderPaid',1,'null',NULL,now())`)
	var events []outbox.Event
	err = c.ReadEvents(ctx, source, fields, TransactionLimits{MaxRows: 2, MaxBytes: 4096}, checkpoint.StartSession(uint64(start)), func(_ context.Context, batch EventBatch) error {
		events = append(events, batch.Events...)
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "row 2: outbox.payload") || len(events) != 1 {
		t.Fatalf("received %d events, error %v", len(events), err)
	}
	checkReleasedSlot(t, c, slot, start)
	return events[0]
}
