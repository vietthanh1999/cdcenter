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
	attempt, err := relay.SubmitTransaction(t.Context(), sink, source, batch.Events)
	if err != nil {
		t.Fatal(err)
	}
	results, err := attempt.WaitForDelivery(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := sink.CloseSink(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(sink.events, batch.Events) || len(results) != len(batch.Events) {
		t.Fatal("committed events or delivery results differ")
	}
	for i, result := range results {
		if result.Transaction != source || result.Index != i || result.EventID != batch.Events[i].ID || result.Err != nil {
			t.Fatalf("unexpected result for row %d: %+v", i, result)
		}
	}
}
