package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
	"github.com/vietthanh1999/cdconnector/internal/outbox"
	"github.com/vietthanh1999/cdconnector/internal/relay"
)

var (
	// ErrDrainTimeout means a delivery was abandoned at the deadline. Its
	// transaction was not acknowledged and will be replayed.
	ErrDrainTimeout = errors.New("app: in-flight delivery did not finish before the shutdown deadline")

	errStuckDelivery = errors.New("app: delivery ignored cancellation, sink left open")
	errStuckStream   = errors.New("app: source stream did not stop in time")
	errStaleFeedback = errors.New("app: final progress was not reported, delivered events may be replayed")
)

// feedbackPoll is short relative to the source's one-second status interval.
const feedbackPoll = 10 * time.Millisecond

// BatchHandler processes one committed transaction. The stream must not call it
// concurrently, since order within an aggregate depends on it.
type BatchHandler func(ctx context.Context, ref relay.TransactionRef, events []outbox.Event) error

// SourceStream reads until ctx ends or a permanent failure. It calls startSession
// once per connection and reports that session's candidate LSN while it runs.
type SourceStream func(ctx context.Context, startSession func(*checkpoint.Manager) BatchHandler) error

// ShutdownLimits bounds a stop. Drain covers in-flight delivery. Cleanup applies
// separately to canceling a late delivery, closing the sink, sending the final
// report and stopping the stream.
type ShutdownLimits struct {
	Drain, Cleanup time.Duration
}

// RunConnector delivers events until the stream fails or ctx ends. When ctx ends
// it stops intake, drains, closes the sink, waits for the final progress report
// and then stops the stream. The stream outlives ctx for that purpose.
//
// The returned progress belongs to the latest connection. ReportedLSN was sent to
// the source, which does not prove that the slot stored it. A clean stop returns
// no error. The connector takes ownership of the sink.
func RunConnector(ctx context.Context, name string, stream SourceStream, sink relay.Sink, policy relay.RetryPolicy, limits ShutdownLimits, logger *slog.Logger) (checkpoint.Progress, error) {
	if stream == nil || sink == nil || logger == nil || limits.Drain <= 0 || limits.Cleanup <= 0 {
		return checkpoint.Progress{}, errors.New("app: connector requires a stream, sink, logger and positive shutdown limits")
	}
	base := context.WithoutCancel(ctx)
	streamCtx, stopStream := context.WithCancel(base)
	defer stopStream()
	deliveryCtx, cancelDelivery := context.WithCancel(base)
	defer cancelDelivery()
	r := &connectorRun{name: name, sink: sink, policy: policy, delivery: deliveryCtx, busy: make(chan struct{}, 1)}

	done := make(chan struct{})
	var streamErr error // Read only after done closes.
	go func() {
		defer close(done)
		streamErr = stream(streamCtx, r.startSession)
	}()
	log := logger.With("component", "connector", "connector", name)
	stopping := false
	select {
	case <-done:
	case <-ctx.Done():
		stopping = true
		log.Info("Connector stopping")
	}

	failures := []error{r.stopDelivery(base, cancelDelivery, limits)}
	if errors.Is(failures[0], errStuckDelivery) {
		// Closing now would race with the delivery that still uses the sink.
		stopStream()
	} else {
		cleanup, cancel := context.WithTimeout(base, limits.Cleanup)
		if err := sink.CloseSink(cleanup); err != nil {
			failures = append(failures, fmt.Errorf("app: close sink: %w", err))
		}
		cancel()
		failures = append(failures, r.waitForFeedback(base, done, limits.Cleanup))
		stopStream()
	}

	timer := time.NewTimer(limits.Cleanup)
	defer timer.Stop()
	select {
	case <-done:
		// Cancellation is the expected result only of a requested stop.
		if !stopping || !errors.Is(streamErr, context.Canceled) {
			failures = append(failures, streamErr)
		}
	case <-timer.C:
		failures = append(failures, errStuckStream)
	}
	progress := r.readProgress()
	err := errors.Join(failures...)
	log.Info("Connector stopped", "clean", err == nil, "candidate_lsn", progress.CandidateLSN, "reported_lsn", progress.ReportedLSN)
	return progress, err
}

// connectorRun is the state shared between the stream and the shutdown sequence.
type connectorRun struct {
	name     string
	sink     relay.Sink
	policy   relay.RetryPolicy
	delivery context.Context
	busy     chan struct{} // Holds a token while a delivery uses the sink.

	mu       sync.Mutex
	stopped  bool
	failure  error // Delivery failure hidden from the stream during a stop.
	progress *checkpoint.Manager
}

func (r *connectorRun) startSession(progress *checkpoint.Manager) BatchHandler {
	r.mu.Lock()
	r.progress = progress
	r.mu.Unlock()
	coordinator := relay.StartCoordinator(r.name, progress)
	return func(ctx context.Context, ref relay.TransactionRef, events []outbox.Event) error {
		// Register even refused transactions. They then hold the checkpoint.
		if err := coordinator.RegisterTransaction(ref, len(events)); err != nil {
			return err
		}
		r.busy <- struct{}{}
		defer func() { <-r.busy }()
		if r.isConnectorStopped() {
			return nil
		}
		err := r.deliverBatch(ctx, coordinator, ref, events)
		if err != nil && r.captureDeliveryError(err) {
			// Keep the stream open so that earlier transactions are still reported.
			return nil
		}
		return err
	}
}

func (r *connectorRun) deliverBatch(ctx context.Context, coordinator *relay.Coordinator, ref relay.TransactionRef, events []outbox.Event) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(r.delivery, cancel)()
	results, err := relay.DeliverTransaction(ctx, r.sink, ref, events, r.policy)
	if err != nil {
		return err
	}
	for _, result := range results {
		if err := coordinator.ApplyDeliveryResult(result); err != nil {
			return err
		}
	}
	return nil
}

func (r *connectorRun) isConnectorStopped() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stopped
}

// captureDeliveryError keeps the error only once a stop has begun.
func (r *connectorRun) captureDeliveryError(err error) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		r.failure = err
	}
	return r.stopped
}

func (r *connectorRun) readProgress() checkpoint.Progress {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.progress == nil {
		return checkpoint.Progress{}
	}
	return r.progress.ReadProgress()
}

// stopDelivery refuses new work and waits for the current delivery. Nothing
// uses the sink afterwards unless the error includes errStuckDelivery.
func (r *connectorRun) stopDelivery(ctx context.Context, cancelDelivery context.CancelFunc, limits ShutdownLimits) error {
	r.mu.Lock()
	r.stopped = true
	r.mu.Unlock()
	if r.waitForDelivery(ctx, limits.Drain) {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.failure
	}
	cancelDelivery()
	if !r.waitForDelivery(ctx, limits.Cleanup) {
		return errors.Join(ErrDrainTimeout, errStuckDelivery)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failure == nil {
		return nil // The delivery succeeded just as the deadline passed.
	}
	if errors.Is(r.failure, context.Canceled) {
		return ErrDrainTimeout
	}
	return errors.Join(ErrDrainTimeout, r.failure)
}

func (r *connectorRun) waitForDelivery(ctx context.Context, limit time.Duration) bool {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	select {
	case r.busy <- struct{}{}:
		<-r.busy
		return true
	case <-ctx.Done():
		return false
	}
}

// waitForFeedback relies on the stream's periodic reports. An ended stream can
// send none, so waiting for it is pointless.
func (r *connectorRun) waitForFeedback(ctx context.Context, done <-chan struct{}, limit time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	ticker := time.NewTicker(feedbackPoll)
	defer ticker.Stop()
	for {
		if progress := r.readProgress(); progress.ReportedLSN >= progress.CandidateLSN {
			return nil
		}
		select {
		case <-ctx.Done():
			return errStaleFeedback
		case <-done:
			return errStaleFeedback
		case <-ticker.C:
		}
	}
}
