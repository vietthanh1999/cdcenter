package relay

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/vietthanh1999/cdconnector/internal/outbox"
)

// TransactionDelivery tracks one submission attempt, including callbacks that
// arrive before SubmitTransaction returns. Separate attempts never share state.
type TransactionDelivery struct {
	mu                 sync.Mutex
	done               chan struct{}
	results            []DeliveryResult
	rowCompleted       []bool
	callbackCount      int
	submissionFinished bool
	submissionErr      error
}

// SubmitTransaction returns a handle even on rejection. The immediate error
// describes submission only. Always wait for accepted records before retrying.
func SubmitTransaction(ctx context.Context, sink Sink, source TransactionRef, events []outbox.Event) (*TransactionDelivery, error) {
	d := &TransactionDelivery{
		done:         make(chan struct{}),
		results:      make([]DeliveryResult, len(events)),
		rowCompleted: make([]bool, len(events)),
	}
	accepted, err := PublishBatch(ctx, sink, source, events, d.collectDeliveryResult)
	if err != nil {
		err = fmt.Errorf("relay: submit row %d: %w", accepted, err)
	}
	d.mu.Lock()
	d.results = d.results[:accepted]
	d.submissionFinished = true
	d.submissionErr = err
	d.completeTransactionIfReady()
	d.mu.Unlock()
	return d, err
}

func (d *TransactionDelivery) collectDeliveryResult(result DeliveryResult) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.rowCompleted[result.Index] {
		return
	}
	d.rowCompleted[result.Index] = true
	d.results[result.Index] = result
	d.callbackCount++
	d.completeTransactionIfReady()
}

// Called with mu held. Only the final transition closes done.
func (d *TransactionDelivery) completeTransactionIfReady() {
	if d.submissionFinished && d.callbackCount == len(d.results) {
		close(d.done)
	}
}

// WaitForDelivery returns accepted rows in source order and joins submission and
// delivery errors. Canceling a wait leaves the attempt available for another wait.
func (d *TransactionDelivery) WaitForDelivery(ctx context.Context) ([]DeliveryResult, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-d.done:
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var failures []error
	if d.submissionErr != nil {
		failures = append(failures, d.submissionErr)
	}
	for _, result := range d.results {
		if result.Err != nil {
			failures = append(failures, fmt.Errorf("relay: deliver row %d: %w", result.Index, result.Err))
		}
	}
	return slices.Clone(d.results), errors.Join(failures...)
}
