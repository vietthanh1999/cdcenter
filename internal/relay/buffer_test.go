package relay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/vietthanh1999/cdconnector/internal/outbox"
)

// These tests live inside the package to compare the retained queue with its
// limits while other goroutines use it.

func openTestBuffer(t *testing.T, events int, size int64) *EventBuffer {
	t.Helper()
	buffer, err := OpenBuffer(BufferLimits{MaxEvents: events, MaxBytes: size})
	if err != nil {
		t.Fatal(err)
	}
	return buffer
}

func buildSizedEvent(index, size int) BufferedEvent {
	return BufferedEvent{
		Transaction: TransactionRef{Connector: "orders", XID: 7, EndLSN: 100},
		Index:       index,
		Event:       outbox.Event{Payload: bytes.Repeat([]byte("1"), size)},
	}
}

func addTestEvent(t *testing.T, buffer *EventBuffer, event BufferedEvent) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := buffer.AddEvent(ctx, event); err != nil {
		t.Fatal(err)
	}
}

func removeTestEvent(t *testing.T, buffer *EventBuffer, index int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	event, err := buffer.RemoveEvent(ctx)
	if err != nil || event.Index != index {
		t.Fatalf("got event %d, %v; want event %d", event.Index, err, index)
	}
}

func startCommand(command func() error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- command() }()
	return done
}

func checkBlockedCommand(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("returned %v instead of waiting", err)
	case <-time.After(20 * time.Millisecond):
	}
}

func checkCommandResult(t *testing.T, done <-chan error, want error) {
	t.Helper()
	select {
	case err := <-done:
		if !errors.Is(err, want) {
			t.Fatalf("got %v, want %v", err, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("still waiting")
	}
}

// validateBufferLimits recounts the queue instead of trusting its byte counter.
func validateBufferLimits(b *EventBuffer) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	var total int64
	for _, item := range b.queue {
		total += countEventBytes(item.Event)
	}
	if len(b.queue) > b.limits.MaxEvents || total > b.limits.MaxBytes || total != b.bytes {
		return fmt.Errorf("queue holds %d events and %d bytes (counted %d), limits %+v", len(b.queue), total, b.bytes, b.limits)
	}
	return nil
}

func TestBufferLimitsBlockWriters(t *testing.T) {
	for _, tc := range []struct {
		name        string
		events      int
		bytes       int64
		first, next int
	}{
		{"event count", 1, 100, 1, 1},
		{"byte count", 3, 100, 80, 30},
		{"exact byte limit", 3, 100, 100, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buffer := openTestBuffer(t, tc.events, tc.bytes)
			addTestEvent(t, buffer, buildSizedEvent(0, tc.first))
			done := startCommand(func() error { return buffer.AddEvent(context.Background(), buildSizedEvent(1, tc.next)) })
			checkBlockedCommand(t, done)
			removeTestEvent(t, buffer, 0)
			checkCommandResult(t, done, nil)
			removeTestEvent(t, buffer, 1)
			if err := validateBufferLimits(buffer); err != nil || buffer.bytes != 0 {
				t.Fatal(buffer.bytes, err)
			}
		})
	}
}

func TestLargeEventKeepsWriteOrder(t *testing.T) {
	buffer := openTestBuffer(t, 10, 100)
	addTestEvent(t, buffer, buildSizedEvent(0, 50))
	large := startCommand(func() error { return buffer.AddEvent(context.Background(), buildSizedEvent(1, 90)) })
	checkBlockedCommand(t, large)
	small := startCommand(func() error { return buffer.AddEvent(context.Background(), buildSizedEvent(2, 1)) })
	checkBlockedCommand(t, small)
	removeTestEvent(t, buffer, 0)
	checkCommandResult(t, large, nil)
	checkCommandResult(t, small, nil)
	removeTestEvent(t, buffer, 1)
	removeTestEvent(t, buffer, 2)
}

func TestOversizedEventLeavesBuffer(t *testing.T) {
	buffer := openTestBuffer(t, 2, 10)
	addTestEvent(t, buffer, buildSizedEvent(0, 5))
	if err := buffer.AddEvent(context.Background(), buildSizedEvent(1, 11)); !errors.Is(err, ErrEventTooLarge) {
		t.Fatal(err)
	}
	addTestEvent(t, buffer, buildSizedEvent(2, 5))
	removeTestEvent(t, buffer, 0)
	removeTestEvent(t, buffer, 2)
}

func TestEventBytesIncludeFields(t *testing.T) {
	event := outbox.Event{ID: "a", AggregateType: "bb", AggregateID: "ccc", EventType: "dddd",
		Payload: []byte("12345"), Headers: map[string]string{"six": "six", "k": ""}}
	if got := countEventBytes(event); got != 22 {
		t.Fatalf("got %d bytes, want 22", got)
	}
}

func TestInvalidBufferLimits(t *testing.T) {
	for _, limits := range []BufferLimits{{0, 1}, {1, 0}, {-1, 1}, {1, -1}} {
		if _, err := OpenBuffer(limits); err == nil {
			t.Errorf("accepted %+v", limits)
		}
	}
}

func TestCloseBufferReleasesWriters(t *testing.T) {
	buffer := openTestBuffer(t, 1, 100)
	addTestEvent(t, buffer, buildSizedEvent(0, 1))
	var writers []<-chan error
	for i := 1; i <= 3; i++ {
		writers = append(writers, startCommand(func() error { return buffer.AddEvent(context.Background(), buildSizedEvent(i, 1)) }))
	}
	for _, done := range writers {
		checkBlockedCommand(t, done)
	}
	buffer.CloseBuffer()
	buffer.CloseBuffer()
	for _, done := range writers {
		checkCommandResult(t, done, ErrBufferClosed)
	}
	removeTestEvent(t, buffer, 0)
	if _, err := buffer.RemoveEvent(context.Background()); !errors.Is(err, ErrBufferClosed) {
		t.Fatal(err)
	}
	if err := buffer.AddEvent(context.Background(), buildSizedEvent(4, 1)); !errors.Is(err, ErrBufferClosed) {
		t.Fatal(err)
	}
}

func TestCloseBufferReleasesReaders(t *testing.T) {
	buffer := openTestBuffer(t, 1, 100)
	var readers []<-chan error
	for range 3 {
		readers = append(readers, startCommand(func() error { _, err := buffer.RemoveEvent(context.Background()); return err }))
	}
	for _, done := range readers {
		checkBlockedCommand(t, done)
	}
	buffer.CloseBuffer()
	for _, done := range readers {
		checkCommandResult(t, done, ErrBufferClosed)
	}
}

func TestCancellationKeepsBufferState(t *testing.T) {
	buffer := openTestBuffer(t, 1, 100)
	ctx, cancel := context.WithCancel(context.Background())
	reader := startCommand(func() error { _, err := buffer.RemoveEvent(ctx); return err })
	checkBlockedCommand(t, reader)
	cancel()
	checkCommandResult(t, reader, context.Canceled)

	addTestEvent(t, buffer, buildSizedEvent(0, 1))
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	// One writer waits for capacity and the other waits for its turn.
	first := startCommand(func() error { return buffer.AddEvent(ctx, buildSizedEvent(1, 1)) })
	second := startCommand(func() error { return buffer.AddEvent(ctx, buildSizedEvent(2, 1)) })
	checkBlockedCommand(t, first)
	checkBlockedCommand(t, second)
	cancel()
	checkCommandResult(t, first, context.Canceled)
	checkCommandResult(t, second, context.Canceled)
	if _, err := buffer.RemoveEvent(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	removeTestEvent(t, buffer, 0)
	addTestEvent(t, buffer, buildSizedEvent(3, 1))
	removeTestEvent(t, buffer, 3)
}

func TestConcurrentEventsRespectLimits(t *testing.T) {
	const writers, readers, perWriter = 4, 3, 500
	buffer := openTestBuffer(t, 7, 256)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var writing, reading sync.WaitGroup
	for writer := range writers {
		writing.Add(1)
		go func() {
			defer writing.Done()
			for i := range perWriter {
				index := writer*perWriter + i
				if err := buffer.AddEvent(ctx, buildSizedEvent(index, index*37%257)); err != nil {
					t.Error(err)
					return
				}
				if err := validateBufferLimits(buffer); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	received := make([][]BufferedEvent, readers)
	for reader := range readers {
		reading.Add(1)
		go func() {
			defer reading.Done()
			for {
				event, err := buffer.RemoveEvent(ctx)
				if errors.Is(err, ErrBufferClosed) {
					return
				}
				if err != nil {
					t.Error(err)
					return
				}
				received[reader] = append(received[reader], event)
			}
		}()
	}
	writing.Wait()
	buffer.CloseBuffer()
	reading.Wait()

	seen := make(map[int]bool)
	for _, events := range received {
		last := make(map[int]int)
		for _, event := range events {
			writer := event.Index / perWriter
			if previous, ok := last[writer]; ok && event.Index <= previous {
				t.Errorf("event %d arrived after %d", event.Index, previous)
			}
			last[writer] = event.Index
			if seen[event.Index] || len(event.Event.Payload) != event.Index*37%257 || event.Transaction.EndLSN != 100 {
				t.Errorf("unexpected or repeated event %d", event.Index)
			}
			seen[event.Index] = true
		}
	}
	if len(seen) != writers*perWriter || buffer.bytes != 0 {
		t.Fatalf("received %d events, %d bytes left", len(seen), buffer.bytes)
	}
}
