package relay_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/vietthanh1999/cdconnector/internal/outbox"
	"github.com/vietthanh1999/cdconnector/internal/relay"
)

func TestDelayedFailureStaysWithOriginalTransaction(t *testing.T) {
	sink := new(fakeSink)
	source := relay.TransactionRef{Connector: "orders", XID: 1, EndLSN: 100}
	events := []outbox.Event{{ID: "same"}, {ID: "same"}}
	first, err := relay.SubmitTransaction(t.Context(), sink, source, events)
	if err != nil {
		t.Fatal(err)
	}
	next := relay.TransactionRef{Connector: "orders", XID: 2, EndLSN: 200}
	second, err := relay.SubmitTransaction(t.Context(), sink, next, events[:1])
	if err != nil {
		t.Fatal(err)
	}
	sink.completeEvent(2, nil)
	got, err := second.WaitForDelivery(t.Context())
	if err != nil || !slices.Equal(got, []relay.DeliveryResult{{Transaction: next, EventID: "same"}}) {
		t.Fatalf("second: %v, %v", got, err)
	}
	// A duplicate acknowledgment cannot stand in for a missing row.
	duplicate := sink.pending[1]
	sink.completeEvent(1, nil)
	duplicate(nil)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if got, err := first.WaitForDelivery(ctx); got != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("pending transaction: %v, %v", got, err)
	}
	failure := errors.New("broker rejected record")
	sink.completeEvent(0, failure)
	got, err = first.WaitForDelivery(t.Context())
	want := []relay.DeliveryResult{
		{Transaction: source, Index: 0, EventID: "same", Err: failure},
		{Transaction: source, Index: 1, EventID: "same"},
	}
	if !errors.Is(err, failure) || !slices.Equal(got, want) {
		t.Fatalf("first: %v, %v", got, err)
	}
}

func TestPartialSubmissionFailsTransaction(t *testing.T) {
	sink := &fakeSink{rejectID: "bad"}
	events := []outbox.Event{{ID: "accepted"}, {ID: "bad"}, {ID: "skipped"}}
	attempt, submitErr := relay.SubmitTransaction(t.Context(), sink, relay.TransactionRef{}, events)
	if submitErr == nil || len(sink.pending) != 1 {
		t.Fatalf("pending %d, error %v", len(sink.pending), submitErr)
	}
	sink.completeEvent(0, nil)
	results, err := attempt.WaitForDelivery(t.Context())
	if !errors.Is(err, submitErr) || len(results) != 1 || results[0].Err != nil || results[0].EventID != "accepted" {
		t.Fatalf("results %v, error %v", results, err)
	}
}

func TestConcurrentCallbacksPreserveRowOrder(t *testing.T) {
	sink := new(fakeSink)
	events := make([]outbox.Event, 32)
	attempt, err := relay.SubmitTransaction(t.Context(), sink, relay.TransactionRef{}, events)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for _, complete := range sink.pending {
		wg.Add(1)
		go func() {
			defer wg.Done()
			complete(nil)
		}()
	}
	results, err := attempt.WaitForDelivery(t.Context())
	wg.Wait()
	if err != nil || len(results) != len(events) {
		t.Fatalf("results %v, error %v", results, err)
	}
	for i, result := range results {
		if result.Index != i || result.Err != nil {
			t.Fatalf("row %d: %+v", i, result)
		}
	}
}

func TestTransactionPreservesBothFailures(t *testing.T) {
	sink := &fakeSink{rejectID: "bad"}
	attempt, submitErr := relay.SubmitTransaction(t.Context(), sink, relay.TransactionRef{}, []outbox.Event{{ID: "first"}, {ID: "bad"}})
	if submitErr == nil {
		t.Fatal("expected rejection")
	}
	brokerErr := errors.New("broker failure")
	sink.completeEvent(0, brokerErr)
	results, err := attempt.WaitForDelivery(t.Context())
	if !errors.Is(err, submitErr) || !errors.Is(err, brokerErr) || len(results) != 1 {
		t.Fatalf("results %v, error %v", results, err)
	}
	results[0].Err = nil
	again, err := attempt.WaitForDelivery(t.Context())
	if !errors.Is(err, brokerErr) || !errors.Is(again[0].Err, brokerErr) {
		t.Fatal("caller changed the stored result")
	}
}
