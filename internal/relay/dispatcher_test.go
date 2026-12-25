package relay

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/vietthanh1999/cdconnector/internal/outbox"
)

const recordTestTimeout = 5 * time.Second

func buildSourceRecord(id string, index int) SourceRecord {
	return SourceRecord{Index: index, Event: outbox.Event{AggregateType: "orders", AggregateID: id}}
}

// findRecordKey returns an aggregate ID assigned to the requested worker.
func findRecordKey(t *testing.T, worker, workers int) string {
	t.Helper()
	for i := range 10_000 {
		id := fmt.Sprintf("key-%d", i)
		if resolveRecordWorker(buildSourceRecord(id, 0).Event, workers) == worker {
			return id
		}
	}
	t.Fatalf("no key for worker %d", worker)
	return ""
}

func waitForResult(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(recordTestTimeout):
		t.Fatal("workers did not stop")
		return nil
	}
}

func TestRecordKey(t *testing.T) {
	// Fixed values catch a hash that changes between processes or releases.
	for _, tc := range []struct {
		kind, id string
		want     int
	}{{"orders", "42", 32}, {"orders", "0042", 16}, {"payments", "42", 916}} {
		event := outbox.Event{AggregateType: tc.kind, AggregateID: tc.id}
		for i := range 100 {
			event.ID = fmt.Sprint(i)
			if got := resolveRecordWorker(event, 1024); got != tc.want {
				t.Fatalf("%s/%s: worker %d, want %d", tc.kind, tc.id, got, tc.want)
			}
		}
	}
	left := outbox.Event{AggregateType: "ab", AggregateID: "c"}
	right := outbox.Event{AggregateType: "a", AggregateID: "bc"}
	if resolveRecordWorker(left, 1<<30) == resolveRecordWorker(right, 1<<30) {
		t.Fatal("aggregate boundary ignored")
	}
}

func TestWorkerLimits(t *testing.T) {
	processRecord := func(context.Context, SourceRecord) error { return nil }
	records := make(chan SourceRecord)
	close(records)
	for _, tc := range []struct {
		limits WorkerLimits
		valid  bool
	}{
		{WorkerLimits{0, 1}, false}, {WorkerLimits{-1, 1}, false},
		{WorkerLimits{2, 1}, false}, {WorkerLimits{1, 0}, false},
		{WorkerLimits{1, 1}, true}, {WorkerLimits{3, 4}, true},
	} {
		err := ProcessRecords(context.Background(), tc.limits, records, processRecord)
		if (err == nil) != tc.valid {
			t.Errorf("%+v: %v", tc.limits, err)
		}
	}
	if ProcessRecords(context.Background(), WorkerLimits{1, 1}, nil, processRecord) == nil {
		t.Error("accepted a nil channel")
	}
	if ProcessRecords(context.Background(), WorkerLimits{1, 1}, records, nil) == nil {
		t.Error("accepted a nil processor")
	}
}

// Each worker waits for the other, so sequential processing cannot finish.
func TestConcurrentRecords(t *testing.T) {
	first, second := findRecordKey(t, 0, 2), findRecordKey(t, 1, 2)
	records := make(chan SourceRecord, 2)
	records <- buildSourceRecord(first, 0)
	records <- buildSourceRecord(second, 0)
	close(records)
	started := map[string]chan struct{}{first: make(chan struct{}), second: make(chan struct{})}
	peer := map[string]string{first: second, second: first}
	ctx, cancel := context.WithTimeout(context.Background(), recordTestTimeout)
	defer cancel()
	err := ProcessRecords(ctx, WorkerLimits{2, 2}, records, func(ctx context.Context, record SourceRecord) error {
		id := record.Event.AggregateID
		close(started[id])
		select {
		case <-started[peer[id]]:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestRecordOrder(t *testing.T) {
	const keys, perKey = 20, 50
	failure := errors.New("process failed")
	for _, mode := range []string{"success", "error", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			for range 20 {
				ctx, cancel := context.WithCancel(context.Background())
				records := make(chan SourceRecord, keys*perKey)
				for index := range perKey {
					for key := range keys {
						records <- buildSourceRecord(fmt.Sprint(key), index)
					}
				}
				close(records)
				var mu sync.Mutex
				next, active := map[string]int{}, map[string]bool{}
				stopped := ""
				err := ProcessRecords(ctx, WorkerLimits{4, 32}, records, func(_ context.Context, record SourceRecord) error {
					id := record.Event.AggregateID
					mu.Lock()
					if active[id] || next[id] != record.Index || id == stopped {
						t.Errorf("key %s: record %d started, want %d (active=%t, stopped=%q)", id, record.Index, next[id], active[id], stopped)
					}
					active[id] = true
					mu.Unlock()
					time.Sleep(time.Microsecond)
					mu.Lock()
					defer mu.Unlock()
					active[id] = false
					if id == "7" && record.Index == 10 && mode != "success" {
						stopped = id
						if mode == "error" {
							return failure
						}
						cancel()
					}
					next[id]++
					return nil
				})
				cancel()
				want := map[string]error{"success": nil, "error": failure, "cancel": context.Canceled}[mode]
				if !errors.Is(err, want) {
					t.Fatalf("got %v, want %v", err, want)
				}
				if mode == "success" {
					for key := range keys {
						if got := next[fmt.Sprint(key)]; got != perKey {
							t.Fatalf("key %d: processed %d of %d", key, got, perKey)
						}
					}
				}
			}
		})
	}
}

func TestCanceledRecords(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	records := make(chan SourceRecord)
	started, done := make(chan struct{}, 2), make(chan error, 1)
	var mu sync.Mutex
	exited := 0
	go func() {
		done <- ProcessRecords(ctx, WorkerLimits{2, 2}, records, func(ctx context.Context, _ SourceRecord) error {
			started <- struct{}{}
			<-ctx.Done()
			mu.Lock()
			defer mu.Unlock()
			exited++
			return ctx.Err()
		})
	}()
	for worker := range 2 {
		records <- buildSourceRecord(findRecordKey(t, worker, 2), 0)
	}
	<-started
	<-started
	cancel()
	if err := waitForResult(t, done); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if exited != 2 {
		t.Fatalf("%d workers exited before return, want 2", exited)
	}
}

func TestIdleRecords(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- ProcessRecords(ctx, WorkerLimits{4, 4}, make(chan SourceRecord), func(context.Context, SourceRecord) error { return nil })
	}()
	cancel()
	if err := waitForResult(t, done); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestRecordCapacity(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	records, done := make(chan SourceRecord), make(chan error, 1)
	go func() {
		done <- ProcessRecords(ctx, WorkerLimits{2, 5}, records, func(ctx context.Context, _ SourceRecord) error {
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	// Shares are 3 and 2. The sixth record is held while waiting for a place.
	for i, worker := range []int{0, 0, 0, 1, 1, 0} {
		select {
		case records <- buildSourceRecord(findRecordKey(t, worker, 2), i):
		case <-time.After(recordTestTimeout):
			t.Fatalf("record %d was not accepted", i)
		}
	}
	select {
	case records <- buildSourceRecord(findRecordKey(t, 1, 2), 6):
		t.Fatal("accepted a record beyond the capacity")
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	if err := waitForResult(t, done); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
