package relay_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vietthanh1999/cdconnector/internal/outbox"
	"github.com/vietthanh1999/cdconnector/internal/relay"
)

var (
	errBrokerDown = fmt.Errorf("%w: broker down", relay.ErrTransient)
	errDenied     = errors.New("access denied")
)

// scriptedSink replays outcomes per event. Rejections return from PublishEvent
// and failures arrive through the callback. Exhausted scripts succeed.
type scriptedSink struct {
	fakeSink
	rejections map[string][]error
	failures   map[string][]error
	sent       []string
}

func (s *scriptedSink) PublishEvent(ctx context.Context, event outbox.Event, complete func(error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if script := s.rejections[event.ID]; len(script) > 0 {
		s.rejections[event.ID] = script[1:]
		return script[0]
	}
	s.sent = append(s.sent, event.ID)
	var failure error
	if script := s.failures[event.ID]; len(script) > 0 {
		s.failures[event.ID] = script[1:]
		failure = script[0]
	}
	complete(failure)
	return nil
}

func buildRetryEvents(ids ...string) []outbox.Event {
	events := make([]outbox.Event, len(ids))
	for i, id := range ids {
		events[i] = outbox.Event{ID: id, AggregateType: "order", AggregateID: id[:1]}
	}
	return events
}

func buildFastPolicy() relay.RetryPolicy {
	return relay.RetryPolicy{InitialDelay: time.Millisecond, MaxDelay: 4 * time.Millisecond}
}

func TestRetryDeliversOnceToCheckpoint(t *testing.T) {
	c, progress := startCoordinator(t, 102, 103)
	registerTransaction(t, c, 103, 3)
	sink := &scriptedSink{
		rejections: map[string][]error{"B1": {errBrokerDown, errBrokerDown}},
		failures:   map[string][]error{"A1": {errBrokerDown}, "A2": {errBrokerDown}},
	}
	ref := buildTransactionRef(103)
	results, err := relay.DeliverTransaction(t.Context(), sink, ref, buildRetryEvents("A1", "B1", "A2"), buildFastPolicy())
	if err != nil {
		t.Fatal(err)
	}
	want := []relay.DeliveryResult{
		{Transaction: ref, Index: 0, EventID: "A1"}, {Transaction: ref, Index: 1, EventID: "B1"}, {Transaction: ref, Index: 2, EventID: "A2"},
	}
	if !slices.Equal(results, want) {
		t.Fatalf("results = %+v, want %+v", results, want)
	}
	checkCandidateLSN(t, progress, 102)
	for i, result := range results {
		if err := c.ApplyDeliveryResult(result); err != nil {
			t.Fatal(err)
		}
		if i < len(results)-1 {
			checkCandidateLSN(t, progress, 102)
		}
	}
	checkCandidateLSN(t, progress, 103)
}

func TestRetryPreservesAggregateOrder(t *testing.T) {
	for _, tc := range []struct {
		name       string
		rejections map[string][]error
		failures   map[string][]error
		want       string
	}{
		{"failed row repeats its later rows", nil, map[string][]error{"A1": {errBrokerDown}}, "A1 B1 A2 B2 A1 A2"},
		{"earlier rows stay delivered", nil, map[string][]error{"A2": {errBrokerDown}}, "A1 B1 A2 B2 A2"},
		{"repeated row fails again", nil, map[string][]error{"A1": {errBrokerDown}, "A2": {nil, errBrokerDown}}, "A1 B1 A2 B2 A1 A2 A2"},
		{"rejection resumes the unsent rows", map[string][]error{"A2": {errBrokerDown}}, nil, "A1 B1 A2 B2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sink := &scriptedSink{rejections: tc.rejections, failures: tc.failures}
			if _, err := relay.DeliverTransaction(t.Context(), sink, relay.TransactionRef{}, buildRetryEvents("A1", "B1", "A2", "B2"), buildFastPolicy()); err != nil {
				t.Fatal(err)
			}
			if got := strings.Join(sink.sent, " "); got != tc.want {
				t.Fatalf("sent %s, want %s", got, tc.want)
			}
		})
	}
}

func TestPermanentFailureStopsRetry(t *testing.T) {
	for _, tc := range []struct {
		name string
		sink *scriptedSink
		row  string
	}{
		{"delivery", &scriptedSink{failures: map[string][]error{"A2": {errDenied}}}, "row 1"},
		{"rejection", &scriptedSink{rejections: map[string][]error{"A2": {errDenied}}}, "row 1"},
		{"mixed with transient", &scriptedSink{failures: map[string][]error{"A1": {errBrokerDown}, "A2": {errDenied}}}, "row 1"},
		// The second attempt contains only A2, which must keep its original number.
		{"after a transient failure", &scriptedSink{failures: map[string][]error{"A2": {errBrokerDown, errDenied}}}, "row 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			results, err := relay.DeliverTransaction(t.Context(), tc.sink, relay.TransactionRef{}, buildRetryEvents("A1", "A2"), buildFastPolicy())
			if results != nil || !errors.Is(err, errDenied) || !strings.Contains(err.Error(), tc.row) {
				t.Fatalf("results %v, error %v", results, err)
			}
		})
	}
}

func TestCancellationStopsDelivery(t *testing.T) {
	t.Run("during backoff", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		policy := relay.RetryPolicy{InitialDelay: time.Hour, MaxDelay: time.Hour, OnRetry: func(error, time.Duration) { cancel() }}
		sink := &scriptedSink{failures: map[string][]error{"A1": {errBrokerDown}}}
		results, err := relay.DeliverTransaction(ctx, sink, relay.TransactionRef{}, buildRetryEvents("A1"), policy)
		if results != nil || !errors.Is(err, context.Canceled) || len(sink.sent) != 1 {
			t.Fatalf("results %v, sent %v, error %v", results, sink.sent, err)
		}
	})
	t.Run("during delivery", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		defer cancel()
		sink := new(fakeSink) // Accepts the event and never completes it.
		results, err := relay.DeliverTransaction(ctx, sink, relay.TransactionRef{}, buildRetryEvents("A1"), buildFastPolicy())
		if results != nil || !errors.Is(err, context.DeadlineExceeded) || len(sink.pending) != 1 {
			t.Fatalf("results %v, pending %d, error %v", results, len(sink.pending), err)
		}
	})
}

func TestRetryPolicyLimitsDelays(t *testing.T) {
	var waits []time.Duration
	policy := buildFastPolicy()
	policy.OnRetry = func(cause error, delay time.Duration) {
		if !errors.Is(cause, relay.ErrTransient) {
			t.Errorf("unexpected cause %v", cause)
		}
		waits = append(waits, delay)
	}
	failures := slices.Repeat([]error{errBrokerDown}, 40)
	sink := &scriptedSink{failures: map[string][]error{"A1": failures}}
	if _, err := relay.DeliverTransaction(t.Context(), sink, relay.TransactionRef{}, buildRetryEvents("A1"), policy); err != nil {
		t.Fatal(err)
	}
	if len(waits) != len(failures) {
		t.Fatalf("observed %d retries, want %d", len(waits), len(failures))
	}
	for i, wait := range waits {
		limit := min(policy.InitialDelay<<min(i, 10), policy.MaxDelay)
		if wait < limit/2 || wait > limit {
			t.Errorf("retry %d waited %s, want %s to %s", i, wait, limit/2, limit)
		}
	}
	if slices.Max(waits[2:]) == slices.Min(waits[2:]) {
		t.Error("delays have no jitter")
	}
}

func TestInvalidRetryPolicy(t *testing.T) {
	for _, policy := range []relay.RetryPolicy{{}, {InitialDelay: 2, MaxDelay: 1}, {InitialDelay: -1, MaxDelay: 1}} {
		if _, err := relay.DeliverTransaction(t.Context(), new(fakeSink), relay.TransactionRef{}, nil, policy); err == nil {
			t.Errorf("accepted %+v", policy)
		}
	}
	if results, err := relay.DeliverTransaction(t.Context(), new(fakeSink), relay.TransactionRef{}, nil, relay.BuildRetryPolicy()); err != nil || len(results) != 0 {
		t.Fatalf("empty transaction: %v, %v", results, err)
	}
}

func TestResetRestartsBackoffDelay(t *testing.T) {
	var delays []time.Duration
	backoff, err := relay.BuildBackoff(relay.RetryPolicy{InitialDelay: time.Millisecond, MaxDelay: 8 * time.Millisecond, OnRetry: func(_ error, delay time.Duration) {
		delays = append(delays, delay)
	}})
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if err := backoff.WaitBackoff(t.Context(), relay.ErrTransient); err != nil {
			t.Fatal(err)
		}
	}
	backoff.ResetBackoff()
	if err := backoff.WaitBackoff(t.Context(), relay.ErrTransient); err != nil {
		t.Fatal(err)
	}
	if delays[2] < 2*time.Millisecond || delays[3] > time.Millisecond {
		t.Fatalf("unexpected delays %v", delays)
	}
}
