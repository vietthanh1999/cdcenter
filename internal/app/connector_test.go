package app

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
	"github.com/vietthanh1999/cdconnector/internal/outbox"
	"github.com/vietthanh1999/cdconnector/internal/relay"
)

// shutdownFixture is both the stream and the sink, so one log records their order.
type shutdownFixture struct {
	mu        sync.Mutex
	steps     []string
	accepted  chan func(error)
	batches   chan uint64
	handled   chan uint64
	streamErr chan error
	closeErr  error
	ignoreCtx bool // Never complete an event on cancellation.
	silent    bool // Send no feedback.
}

type shutdownResult struct {
	progress checkpoint.Progress
	err      error
}

func createShutdownFixture() *shutdownFixture {
	return &shutdownFixture{accepted: make(chan func(error), 10), batches: make(chan uint64, 10),
		handled: make(chan uint64, 10), streamErr: make(chan error, 1)}
}

func (f *shutdownFixture) writeHistory(step string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.steps = append(f.steps, step)
}

func (f *shutdownFixture) PublishEvent(ctx context.Context, _ outbox.Event, complete func(error)) error {
	var once sync.Once
	completeEvent := func(err error) { once.Do(func() { complete(err) }) }
	if !f.ignoreCtx {
		context.AfterFunc(ctx, func() { completeEvent(ctx.Err()) })
	}
	f.writeHistory("publish")
	f.accepted <- completeEvent
	return nil
}

func (*shutdownFixture) FlushEvents(context.Context) error { return nil }

func (f *shutdownFixture) CloseSink(context.Context) error {
	f.writeHistory("close sink")
	return f.closeErr
}

// runStream reports progress between batches, as the PostgreSQL reader does.
func (f *shutdownFixture) runStream(ctx context.Context, startSession func(*checkpoint.Manager) BatchHandler) error {
	defer f.writeHistory("stop stream")
	progress := checkpoint.StartSession(10)
	handle := startSession(progress)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-f.streamErr:
			return err
		case lsn := <-f.batches:
			if err := progress.UpdateReadLSN(lsn); err != nil {
				return err
			}
			ref := relay.TransactionRef{Connector: "test", XID: uint32(lsn), EndLSN: lsn}
			if err := handle(ctx, ref, []outbox.Event{{ID: "event"}}); err != nil {
				return err
			}
			f.handled <- lsn
		case <-ticker.C:
			if !f.silent {
				if err := progress.UpdateReportedLSN(progress.BuildProgressReport()); err != nil {
					return err
				}
			}
		}
	}
}

func (f *shutdownFixture) startConnector(ctx context.Context, drain time.Duration) <-chan shutdownResult {
	results := make(chan shutdownResult, 1)
	go func() {
		progress, err := RunConnector(ctx, "test", f.runStream, f, relay.BuildRetryPolicy(),
			ShutdownLimits{Drain: drain, Cleanup: 100 * time.Millisecond}, slog.New(slog.DiscardHandler))
		results <- shutdownResult{progress, err}
	}()
	return results
}

func receiveResult[T any](t *testing.T, values <-chan T) T {
	t.Helper()
	select {
	case value := <-values:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("timed out")
		panic("unreachable")
	}
}

func (f *shutdownFixture) checkHistory(t *testing.T, want ...string) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if !slices.Equal(f.steps, want) {
		t.Fatalf("steps %v, want %v", f.steps, want)
	}
}

func TestShutdownDrainsDelivery(t *testing.T) {
	f := createShutdownFixture()
	ctx, stop := context.WithCancel(t.Context())
	results := f.startConnector(ctx, 5*time.Second)
	f.batches <- 20
	complete := receiveResult(t, f.accepted)
	stop()
	select {
	case result := <-results:
		t.Fatalf("stopped before the delivery finished: %+v", result)
	case <-time.After(30 * time.Millisecond):
	}
	// This transaction arrives after the stop and must hold the checkpoint.
	f.batches <- 30
	complete(nil)
	result := receiveResult(t, results)
	if result.err != nil || result.progress.CandidateLSN != 20 || result.progress.ReportedLSN != 20 {
		t.Fatalf("got %+v", result)
	}
	f.checkHistory(t, "publish", "close sink", "stop stream")
}

func TestStoppedRunRefusesTransactions(t *testing.T) {
	f := createShutdownFixture()
	r := &connectorRun{name: "test", sink: f, policy: relay.BuildRetryPolicy(), delivery: t.Context(), busy: make(chan struct{}, 1), stopped: true}
	progress := checkpoint.StartSession(10)
	handle := r.startSession(progress)
	if err := progress.UpdateReadLSN(30); err != nil {
		t.Fatal(err)
	}
	if err := handle(t.Context(), relay.TransactionRef{Connector: "test", EndLSN: 20}, []outbox.Event{{ID: "late"}}); err != nil {
		t.Fatal(err)
	}
	// Even a later transaction without rows cannot pass the refused one.
	if err := handle(t.Context(), relay.TransactionRef{Connector: "test", EndLSN: 30}, nil); err != nil {
		t.Fatal(err)
	}
	if got := progress.ReadProgress().CandidateLSN; got != 10 || len(f.accepted) != 0 {
		t.Fatalf("candidate %d after %d submissions", got, len(f.accepted))
	}
}

func TestShutdownTimeoutKeepsTransaction(t *testing.T) {
	f := createShutdownFixture()
	ctx, stop := context.WithCancel(t.Context())
	results := f.startConnector(ctx, 20*time.Millisecond)
	f.batches <- 20
	receiveResult(t, f.accepted)(nil)
	receiveResult(t, f.handled)
	f.batches <- 30
	receiveResult(t, f.accepted)
	stop()
	result := receiveResult(t, results)
	if !errors.Is(result.err, ErrDrainTimeout) || result.progress.ReadLSN != 30 || result.progress.ReportedLSN != 20 || result.progress.CandidateLSN != 20 {
		t.Fatalf("got %+v", result)
	}
	f.checkHistory(t, "publish", "publish", "close sink", "stop stream")
}

func TestShutdownReportsErrors(t *testing.T) {
	failure := errors.New("failure")
	t.Run("delivery", func(t *testing.T) {
		f := createShutdownFixture()
		ctx, stop := context.WithCancel(t.Context())
		results := f.startConnector(ctx, 5*time.Second)
		f.batches <- 20
		complete := receiveResult(t, f.accepted)
		stop()
		time.Sleep(30 * time.Millisecond) // Let the stop begin before the failure.
		complete(failure)
		if result := receiveResult(t, results); !errors.Is(result.err, failure) || result.progress.ReportedLSN != 10 {
			t.Fatalf("got %+v", result)
		}
		f.checkHistory(t, "publish", "close sink", "stop stream")
	})
	t.Run("stream and sink", func(t *testing.T) {
		f := createShutdownFixture()
		f.closeErr = errors.New("close")
		f.streamErr <- failure
		result := receiveResult(t, f.startConnector(t.Context(), time.Second))
		if !errors.Is(result.err, failure) || !errors.Is(result.err, f.closeErr) {
			t.Fatalf("got %+v", result)
		}
		f.checkHistory(t, "stop stream", "close sink")
	})
	t.Run("missing feedback", func(t *testing.T) {
		f := createShutdownFixture()
		f.silent = true
		ctx, stop := context.WithCancel(t.Context())
		results := f.startConnector(ctx, time.Second)
		f.batches <- 20
		receiveResult(t, f.accepted)(nil)
		receiveResult(t, f.handled)
		stop()
		if result := receiveResult(t, results); !errors.Is(result.err, errStaleFeedback) || result.progress.ReportedLSN != 10 {
			t.Fatalf("got %+v", result)
		}
	})
	t.Run("stuck delivery", func(t *testing.T) {
		f := createShutdownFixture()
		f.ignoreCtx = true
		sink := &stuckSink{shutdownFixture: f, release: make(chan struct{})}
		defer close(sink.release)
		ctx, stop := context.WithCancel(t.Context())
		results := make(chan error, 1)
		go func() {
			_, err := RunConnector(ctx, "test", f.runStream, sink, relay.BuildRetryPolicy(),
				ShutdownLimits{Drain: 10 * time.Millisecond, Cleanup: 20 * time.Millisecond}, slog.New(slog.DiscardHandler))
			results <- err
		}()
		f.batches <- 20
		receiveResult(t, f.accepted)
		stop()
		err := receiveResult(t, results)
		if !errors.Is(err, errStuckDelivery) || !errors.Is(err, errStuckStream) {
			t.Fatalf("got %v", err)
		}
		f.checkHistory(t, "publish") // The sink is still in use and must stay open.
	})
}

// stuckSink blocks inside PublishEvent and ignores cancellation.
type stuckSink struct {
	*shutdownFixture
	release chan struct{}
}

func (s *stuckSink) PublishEvent(ctx context.Context, event outbox.Event, complete func(error)) error {
	err := s.shutdownFixture.PublishEvent(ctx, event, complete)
	<-s.release
	return err
}
