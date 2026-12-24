//go:build integration

package postgres

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
	"github.com/vietthanh1999/cdconnector/internal/config"
)

func TestMappedStreamRefresh(t *testing.T) {
	c, slot := openSlotSession(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	table := pgx.Identifier{"public", slot}.Sanitize()
	pub := pgx.Identifier{slot}.Sanitize()
	source := config.Source{Slot: slot, Publication: slot, Table: "public." + slot}
	executeSQL := func(sql string) {
		t.Helper()
		if _, err := c.sql.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	executeSQL("CREATE TABLE " + table + ` (
  internal_note text DEFAULT 'private', body jsonb, name text, revision smallint,
  ref bigint, kind varchar, event_key text, sent_at timestamptz DEFAULT now())`)
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		for _, stmt := range []string{"DROP PUBLICATION IF EXISTS " + pub, "DROP TABLE " + table} {
			if _, err := c.sql.Exec(cleanup, stmt); err != nil {
				t.Error(err)
			}
		}
	}()
	if err := c.EnsurePublication(ctx, source.Publication, source.Table); err != nil {
		t.Fatal(err)
	}
	start, err := c.EnsureSlot(ctx, slot)
	if err != nil {
		t.Fatal(err)
	}
	insert := "INSERT INTO " + table + " (body,name,revision,ref,kind,event_key) VALUES "
	executeSQL(insert + `('{"ok":true}','OrderPaid',1,1001,'order','first')`)
	executeSQL("ALTER TABLE " + table + " ADD COLUMN extra text DEFAULT 'hidden'")
	executeSQL(insert + `('{}','OrderShipped',2,1001,'order','second')`)
	executeSQL("ALTER TABLE " + table + " RENAME COLUMN body TO renamed")
	executeSQL("INSERT INTO " + table + " DEFAULT VALUES")

	var ids []string
	var boundaries string
	err = c.ReadMappedOutbox(ctx, source, buildCustomFields(), checkpoint.StartSession(uint64(start)), func(_ context.Context, msg MappedMessage) error {
		switch {
		case msg.Begin != nil:
			boundaries += "B"
		case msg.Commit != nil:
			boundaries += "C"
		case msg.Insert != nil:
			boundaries += "I"
			r := msg.Insert
			if string(r.AggregateID) != "1001" || string(r.AggregateType) != "order" || r.Headers != nil || len(r.Timestamp) == 0 {
				t.Fatal("unexpected mapped row")
			}
			ids = append(ids, string(r.ID))
		}
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "outbox.payload") || boundaries != "BICBICB" || strings.Join(ids, ",") != "first,second" {
		t.Fatalf("boundaries %q, IDs %v, error %v", boundaries, ids, err)
	}
	checkReleasedSlot(t, c, slot, start)
}
