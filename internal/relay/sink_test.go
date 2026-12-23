package relay_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/vietthanh1999/cdconnector/internal/outbox"
	"github.com/vietthanh1999/cdconnector/internal/relay"
)

var errClosed = errors.New("sink closed")

// fakeSink queues callbacks until the test completes a record or drains the sink.
// Tests drive it synchronously, without brokers, timers or background workers.
type fakeSink struct {
	events   []outbox.Event
	pending  []func(error)
	closed   bool
	rejectID string
}

func (s *fakeSink) PublishEvent(ctx context.Context, event outbox.Event, complete func(error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed {
		return errClosed
	}
	if s.rejectID != "" && event.ID == s.rejectID {
		return errors.New("event rejected")
	}
	s.events = append(s.events, event)
	s.pending = append(s.pending, complete)
	return nil
}

func (s *fakeSink) completeEvent(i int, err error) {
	complete := s.pending[i]
	s.pending[i] = nil
	complete(err)
}

func (s *fakeSink) FlushEvents(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for i, complete := range s.pending {
		if complete != nil {
			s.completeEvent(i, nil)
		}
	}
	return nil
}

func (s *fakeSink) CloseSink(ctx context.Context) error {
	if s.closed {
		return nil
	}
	if err := s.FlushEvents(ctx); err != nil {
		return err
	}
	s.closed = true
	return nil
}

func TestPublishBatchCorrelatesResults(t *testing.T) {
	sink := new(fakeSink)
	first := relay.TransactionRef{Connector: "orders", XID: 42, EndLSN: 100}
	replay := relay.TransactionRef{Connector: "orders", XID: 43, EndLSN: 120}
	events := []outbox.Event{{ID: "paid", EventType: "OrderPaid"}, {ID: "shipped", EventType: "OrderShipped"}}
	var results []relay.DeliveryResult
	collectResult := func(r relay.DeliveryResult) { results = append(results, r) }
	if n, err := relay.PublishBatch(t.Context(), sink, first, events, collectResult); err != nil || n != 2 {
		t.Fatalf("accepted %d, error %v", n, err)
	}
	if n, err := relay.PublishBatch(t.Context(), sink, replay, events[:1], collectResult); err != nil || n != 1 {
		t.Fatalf("accepted %d, error %v", n, err)
	}
	if len(results) != 0 || sink.events[0].ID != "paid" || sink.events[1].ID != "shipped" {
		t.Fatal("early report or incorrect submission order")
	}
	failure := errors.New("delivery failed")
	sink.completeEvent(2, nil)
	sink.completeEvent(1, failure)
	if err := sink.FlushEvents(t.Context()); err != nil {
		t.Fatal(err)
	}
	want := []relay.DeliveryResult{
		{Transaction: replay, Index: 0, EventID: "paid"},
		{Transaction: first, Index: 1, EventID: "shipped", Err: failure},
		{Transaction: first, Index: 0, EventID: "paid"},
	}
	if !slices.Equal(results, want) {
		t.Fatalf("results %+v, want %+v", results, want)
	}
}

func TestSinkRejectionAndGracefulClose(t *testing.T) {
	sink := &fakeSink{rejectID: "second"}
	var results []relay.DeliveryResult
	collectResult := func(r relay.DeliveryResult) { results = append(results, r) }
	n, err := relay.PublishBatch(t.Context(), sink, relay.TransactionRef{}, []outbox.Event{{ID: "first"}, {ID: "second"}, {ID: "third"}}, collectResult)
	if err == nil || n != 1 || len(sink.events) != 1 || len(results) != 0 {
		t.Fatalf("accepted %d, error %v, reports %v", n, err, results)
	}
	for range 2 {
		if err := sink.CloseSink(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if len(results) != 1 || results[0].EventID != "first" || results[0].Err != nil {
		t.Fatal(results)
	}
	n, err = relay.PublishBatch(t.Context(), sink, relay.TransactionRef{}, []outbox.Event{{ID: "late"}}, collectResult)
	if n != 0 || !errors.Is(err, errClosed) || len(results) != 1 {
		t.Fatalf("accepted %d after close, error %v", n, err)
	}
}

func TestSinkCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	sink := new(fakeSink)
	events := []outbox.Event{{ID: "pending"}}
	var results []relay.DeliveryResult
	collectResult := func(r relay.DeliveryResult) { results = append(results, r) }
	n, err := relay.PublishBatch(ctx, sink, relay.TransactionRef{}, events, collectResult)
	if n != 0 || !errors.Is(err, context.Canceled) || len(sink.events) != 0 {
		t.Fatalf("accepted %d on cancellation, error %v", n, err)
	}
	if _, err := relay.PublishBatch(t.Context(), sink, relay.TransactionRef{}, events, collectResult); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(sink.FlushEvents(ctx), context.Canceled) || !errors.Is(sink.CloseSink(ctx), context.Canceled) || len(results) != 0 {
		t.Fatal("canceled drain reported delivery")
	}
	if err := sink.CloseSink(t.Context()); err != nil || len(results) != 1 {
		t.Fatalf("retry close: %v, results %v", err, results)
	}
}
