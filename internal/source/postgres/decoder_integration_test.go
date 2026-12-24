//go:build integration

package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
)

func TestReadOutboxTransaction(t *testing.T) {
	c, slot := openSlotSession(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	start, err := c.EnsureSlot(ctx, slot)
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.sql.Exec(ctx, `INSERT INTO public.outbox_events
 (id,aggregate_type,aggregate_id,event_type,event_version,payload)
 VALUES (gen_random_uuid(),'order',$1,'OrderPaid',1,'{}'),
 (gen_random_uuid(),'order',$1,'OrderShipped',1,'{}')`, slot)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := c.sql.Exec(context.Background(), "DELETE FROM public.outbox_events WHERE aggregate_id=$1", slot); err != nil {
			t.Error(err)
		}
	}()
	done := errors.New("test transaction complete")
	var sequence, events string
	var final pglogrepl.LSN
	err = c.ReadOutbox(ctx, slot, "order_outbox_pub", fixtureOutboxTable, checkpoint.StartSession(uint64(start)), func(_ context.Context, msg pglogrepl.Message) error {
		sequence += string(byte(msg.Type()))
		switch m := msg.(type) {
		case *pglogrepl.BeginMessage:
			final = m.FinalLSN
		case *pglogrepl.InsertMessage:
			cols := m.Tuple.Columns
			if len(cols) != 8 || string(cols[2].Data) != slot || cols[6].DataType != 'n' {
				return errors.New("unexpected outbox tuple")
			}
			events += string(cols[3].Data) + " "
		case *pglogrepl.CommitMessage:
			if m.TransactionEndLSN <= final || final <= start {
				return errors.New("invalid end LSN")
			}
			return done
		}
		return nil
	})
	if !errors.Is(err, done) || sequence != "BRIIC" || events != "OrderPaid OrderShipped " {
		t.Fatalf("sequence %q, events %q, error %v", sequence, events, err)
	}
	checkReleasedSlot(t, c, slot, start)
}
