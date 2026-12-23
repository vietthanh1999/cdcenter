//go:build integration

package capture_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/vietthanh1999/cdconnector/internal/outbox"
	"github.com/vietthanh1999/cdconnector/internal/relay"
	"github.com/vietthanh1999/cdconnector/internal/source/postgres"
)

// recordingSink completes inline so the capture test needs no Kafka broker.
type recordingSink struct {
	events []outbox.Event
	closed bool
}

func (s *recordingSink) PublishEvent(ctx context.Context, event outbox.Event, complete func(error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed {
		return errors.New("recording sink closed")
	}
	s.events = append(s.events, event)
	complete(nil)
	return nil
}

func (*recordingSink) FlushEvents(ctx context.Context) error { return ctx.Err() }

func (s *recordingSink) CloseSink(ctx context.Context) error {
	if err := s.FlushEvents(ctx); err != nil {
		return err
	}
	s.closed = true
	return nil
}

func checkSinkDelivery(t *testing.T, connector string, batch postgres.EventBatch) {
	t.Helper()
	sink := new(recordingSink)
	source := relay.TransactionRef{Connector: connector, XID: batch.XID, EndLSN: uint64(batch.EndLSN)}
	var results []relay.DeliveryResult
	n, err := relay.PublishBatch(t.Context(), sink, source, batch.Events, func(r relay.DeliveryResult) {
		results = append(results, r)
	})
	if err != nil || n != len(batch.Events) {
		t.Fatalf("accepted %d events: %v", n, err)
	}
	if err := sink.CloseSink(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(sink.events, batch.Events) || len(results) != n {
		t.Fatal("committed events or delivery results differ")
	}
	for i, result := range results {
		if result.Transaction != source || result.Index != i || result.EventID != batch.Events[i].ID || result.Err != nil {
			t.Fatalf("unexpected result for row %d: %+v", i, result)
		}
	}
}
