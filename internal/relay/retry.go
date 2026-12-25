package relay

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/vietthanh1999/cdconnector/internal/outbox"
)

// ErrTransient marks a failure that can succeed without changing the event or
// configuration. Sinks must mark such errors. Anything unmarked is permanent.
var ErrTransient = errors.New("relay: transient delivery failure")

// RetryPolicy bounds the wait between attempts. Attempts are unlimited, since
// giving up on a transient failure would only stall the checkpoint. Use the
// context to stop.
type RetryPolicy struct {
	InitialDelay time.Duration
	MaxDelay     time.Duration
	// OnRetry optionally observes each failed attempt before the wait.
	OnRetry func(cause error, delay time.Duration)
}

// BuildRetryPolicy returns the default delays.
func BuildRetryPolicy() RetryPolicy {
	return RetryPolicy{InitialDelay: 200 * time.Millisecond, MaxDelay: 30 * time.Second}
}

// Backoff tracks the growing wait for one sequence of attempts. It is not safe
// for concurrent use.
type Backoff struct {
	policy RetryPolicy
	delay  time.Duration
}

func BuildBackoff(policy RetryPolicy) (*Backoff, error) {
	if policy.InitialDelay <= 0 || policy.MaxDelay < policy.InitialDelay {
		return nil, errors.New("relay: retry delays must be positive and ordered")
	}
	return &Backoff{policy: policy, delay: policy.InitialDelay}, nil
}

// WaitBackoff reports the cause, waits and doubles the next delay up to the limit.
// It returns early only when ctx ends.
func (b *Backoff) WaitBackoff(ctx context.Context, cause error) error {
	// Keep at least half the delay so jitter cannot cause a tight loop.
	wait := b.delay/2 + rand.N(b.delay-b.delay/2+1)
	if b.policy.OnRetry != nil {
		b.policy.OnRetry(cause, wait)
	}
	if b.delay > b.policy.MaxDelay/2 {
		b.delay = b.policy.MaxDelay
	} else {
		b.delay *= 2
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// ResetBackoff returns to the initial delay after a sustained recovery.
func (b *Backoff) ResetBackoff() { b.delay = b.policy.InitialDelay }

// DeliverTransaction submits a committed batch and retries transient failures
// until every row is delivered. On success it returns one result per row in
// source order. A permanent failure or cancellation returns no results, so the
// caller has nothing to acknowledge. Rows accepted before cancellation may still
// be in flight. Drain or close the sink before reusing their event data.
func DeliverTransaction(ctx context.Context, sink Sink, source TransactionRef, events []outbox.Event, policy RetryPolicy) ([]DeliveryResult, error) {
	backoff, err := BuildBackoff(policy)
	if err != nil {
		return nil, err
	}
	delivered := make([]DeliveryResult, len(events))
	rows := make([]int, len(events))
	for i, event := range events {
		rows[i] = i
		delivered[i] = DeliveryResult{Transaction: source, Index: i, EventID: event.ID}
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(rows) == 0 {
			return delivered, nil
		}
		failed, transient, err := deliverRows(ctx, sink, source, events, rows)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err != nil && !transient {
			return nil, err
		}
		rows = listRetryRows(events, failed)
		if len(rows) == 0 {
			continue
		}
		if err := backoff.WaitBackoff(ctx, err); err != nil {
			return nil, err
		}
	}
}

// deliverRows waits for the final outcome of every accepted row, including after
// a rejection, so a retry never overlaps with an earlier copy of the same row.
func deliverRows(ctx context.Context, sink Sink, source TransactionRef, events []outbox.Event, rows []int) (failed []int, transient bool, err error) {
	batch := make([]outbox.Event, len(rows))
	for i, row := range rows {
		batch[i] = events[row]
	}
	attempt, submitErr := SubmitTransaction(ctx, sink, source, batch)
	results, waitErr := attempt.WaitForDelivery(ctx)
	if waitErr == nil || ctx.Err() != nil {
		return nil, false, ctx.Err()
	}
	// Report original row numbers. A retried batch can start later in the transaction.
	transient = true
	var failures []error
	for i, result := range results {
		if result.Err != nil {
			failed = append(failed, rows[i])
			failures = append(failures, fmt.Errorf("relay: deliver row %d: %w", rows[i], result.Err))
			transient = transient && errors.Is(result.Err, ErrTransient)
		}
	}
	if submitErr != nil {
		failed = append(failed, rows[len(results):]...)
		failures = append(failures, fmt.Errorf("relay: submit row %d: %w", rows[len(results)], errors.Unwrap(submitErr)))
		transient = transient && errors.Is(submitErr, ErrTransient)
	}
	return failed, transient, errors.Join(failures...)
}

// listRetryRows resumes each affected aggregate at its first failed row. Later
// rows of that aggregate repeat even if they succeeded, which leaves the final
// copies in source order. Unaffected aggregates are not sent again.
func listRetryRows(events []outbox.Event, failed []int) []int {
	type aggregate struct{ kind, id string }
	first := make(map[aggregate]int)
	for _, row := range failed {
		key := aggregate{events[row].AggregateType, events[row].AggregateID}
		if _, ok := first[key]; !ok {
			first[key] = row
		}
	}
	var rows []int
	for i, event := range events {
		if start, ok := first[aggregate{event.AggregateType, event.AggregateID}]; ok && i >= start {
			rows = append(rows, i)
		}
	}
	return rows
}
