// Package relay connects committed outbox events to delivery adapters.
package relay

import (
	"context"
	"errors"

	"github.com/vietthanh1999/cdconnector/internal/outbox"
)

// Sink accepts events in submission order. The caller serializes operations.
// Completion callbacks may run inline, concurrently or out of order.
type Sink interface {
	// PublishEvent returns nil on acceptance. An accepted event must complete
	// exactly once, even on cancellation or delivery failure. A rejected event
	// returns an error and must never invoke complete. Treat event data as read-only.
	PublishEvent(ctx context.Context, event outbox.Event, complete func(error)) error

	// FlushEvents waits for all previously accepted callbacks to finish.
	// A successful flush alone says nothing about individual delivery outcomes.
	FlushEvents(ctx context.Context) error

	// CloseSink stops admission, drains pending work and releases resources.
	// Successful close is idempotent. Cancellation must not imply delivery.
	CloseSink(ctx context.Context) error
}

// TransactionRef identifies a committed batch without importing a database driver.
type TransactionRef struct {
	Connector string
	XID       uint32
	EndLSN    uint64
}

// DeliveryResult identifies the original zero-based row within a transaction.
// EventID is the application identity and may repeat on replay.
type DeliveryResult struct {
	Transaction TransactionRef
	Index       int
	EventID     string
	Err         error
}

// PublishBatch submits committed events in order. It reports final outcomes
// for accepted records and stops at the first rejection or cancellation.
// The returned count identifies the accepted prefix, not confirmed deliveries.
// The caller must keep payloads and headers immutable until completion.
func PublishBatch(ctx context.Context, sink Sink, source TransactionRef, events []outbox.Event, report func(DeliveryResult)) (int, error) {
	if sink == nil || report == nil {
		return 0, errors.New("relay: sink and delivery reporter are required")
	}
	for i, event := range events {
		if err := ctx.Err(); err != nil {
			return i, err
		}
		id := event.ID
		err := sink.PublishEvent(ctx, event, func(err error) {
			report(DeliveryResult{Transaction: source, Index: i, EventID: id, Err: err})
		})
		if err != nil {
			return i, err
		}
	}
	return len(events), nil
}
