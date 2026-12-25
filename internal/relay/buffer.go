package relay

import (
	"context"
	"errors"
	"sync"

	"github.com/vietthanh1999/cdconnector/internal/outbox"
)

// BufferLimits bounds queued events and their data independently. Bytes cover
// text fields, payload, header keys and header values, not Go's own overhead.
type BufferLimits struct {
	MaxEvents int
	MaxBytes  int64
}

// BufferedEvent keeps the source position needed to report a delivery result.
type BufferedEvent struct {
	Transaction TransactionRef
	Index       int
	Event       outbox.Event
}

var (
	// ErrEventTooLarge means the event can never fit. Stop the stream instead of
	// skipping the event, which would lose it once the checkpoint advances.
	ErrEventTooLarge = errors.New("relay: event exceeds the buffer byte limit")
	// ErrBufferClosed means the buffer accepts no more events or is drained.
	ErrBufferClosed = errors.New("relay: event buffer is closed")
)

// EventBuffer is a FIFO queue safe for concurrent use. An event counts against
// the limits until RemoveEvent returns it.
type EventBuffer struct {
	limits BufferLimits
	closed chan struct{}

	// Only the goroutine holding a turn waits for capacity or events. This stops
	// small events from overtaking a large one, and one wake-up signal suffices.
	writeTurn, readTurn chan struct{}
	space, ready        chan struct{}

	mu       sync.Mutex
	isClosed bool
	queue    []queuedEvent
	bytes    int64
}

// The size is fixed at admission so removal releases exactly what was charged.
type queuedEvent struct {
	BufferedEvent
	size int64
}

// OpenBuffer creates an empty buffer. Both limits must be positive.
func OpenBuffer(limits BufferLimits) (*EventBuffer, error) {
	if limits.MaxEvents <= 0 || limits.MaxBytes <= 0 {
		return nil, errors.New("relay: buffer event and byte limits must be positive")
	}
	return &EventBuffer{
		limits:    limits,
		closed:    make(chan struct{}),
		writeTurn: make(chan struct{}, 1),
		readTurn:  make(chan struct{}, 1),
		space:     make(chan struct{}, 1),
		ready:     make(chan struct{}, 1),
	}, nil
}

// AddEvent waits until the event fits within both limits. On error the event was
// not queued. The caller must keep its payload and headers immutable afterwards.
func (b *EventBuffer) AddEvent(ctx context.Context, event BufferedEvent) error {
	item := queuedEvent{BufferedEvent: event, size: countEventBytes(event.Event)}
	if item.size > b.limits.MaxBytes {
		return ErrEventTooLarge
	}
	select {
	case b.writeTurn <- struct{}{}:
		defer func() { <-b.writeTurn }()
	case <-b.closed:
		return ErrBufferClosed
	case <-ctx.Done():
		return ctx.Err()
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if added, err := b.insertEvent(item); added || err != nil {
			return err
		}
		select {
		case <-b.space:
		case <-b.closed:
		case <-ctx.Done():
		}
	}
}

// RemoveEvent waits for the oldest event and frees its capacity. After
// CloseBuffer it drains the remaining events, then returns ErrBufferClosed.
func (b *EventBuffer) RemoveEvent(ctx context.Context) (BufferedEvent, error) {
	// A closed buffer still has events to drain, so closing does not skip the
	// turn. The current holder never blocks after close and passes it on.
	select {
	case b.readTurn <- struct{}{}:
		defer func() { <-b.readTurn }()
	case <-ctx.Done():
		return BufferedEvent{}, ctx.Err()
	}
	for {
		if err := ctx.Err(); err != nil {
			return BufferedEvent{}, err
		}
		if event, removed, err := b.releaseEvent(); removed || err != nil {
			return event, err
		}
		select {
		case <-b.ready:
		case <-b.closed:
		case <-ctx.Done():
		}
	}
}

// CloseBuffer stops admission and unblocks waiting callers. It is idempotent
// and keeps queued events available to readers.
func (b *EventBuffer) CloseBuffer() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.isClosed {
		b.isClosed = true
		close(b.closed)
	}
}

func (b *EventBuffer) insertEvent(item queuedEvent) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.isClosed {
		return false, ErrBufferClosed
	}
	if len(b.queue) >= b.limits.MaxEvents || item.size > b.limits.MaxBytes-b.bytes {
		return false, nil
	}
	b.queue = append(b.queue, item)
	b.bytes += item.size
	sendWakeMessage(b.ready)
	return true, nil
}

func (b *EventBuffer) releaseEvent() (BufferedEvent, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.queue) == 0 {
		if b.isClosed {
			return BufferedEvent{}, false, ErrBufferClosed
		}
		return BufferedEvent{}, false, nil
	}
	item := b.queue[0]
	b.queue[0] = queuedEvent{} // Drop the payload reference from the backing array.
	b.queue = b.queue[1:]
	b.bytes -= item.size
	sendWakeMessage(b.space)
	return item.BufferedEvent, true, nil
}

// A pending signal already guarantees that the waiter will check again.
func sendWakeMessage(signal chan<- struct{}) {
	select {
	case signal <- struct{}{}:
	default:
	}
}

func countEventBytes(event outbox.Event) int64 {
	total := int64(len(event.ID)) + int64(len(event.AggregateType)) + int64(len(event.AggregateID)) +
		int64(len(event.EventType)) + int64(len(event.Payload))
	for key, value := range event.Headers {
		total += int64(len(key)) + int64(len(value))
	}
	return total
}
