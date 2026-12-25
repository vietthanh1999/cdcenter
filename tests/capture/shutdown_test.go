//go:build integration

package capture_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/vietthanh1999/cdconnector/internal/app"
	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/outbox"
	"github.com/vietthanh1999/cdconnector/internal/relay"
	"github.com/vietthanh1999/cdconnector/internal/source/postgres"
)

// heldSink leaves the marker in flight until released or canceled.
type heldSink struct {
	recordingSink
	held    chan struct{}
	release chan struct{}
}

func (s *heldSink) PublishEvent(ctx context.Context, event outbox.Event, complete func(error)) error {
	if event.ID != markerID {
		return s.recordingSink.PublishEvent(ctx, event, complete)
	}
	go func() {
		select {
		case <-s.release:
			s.events = append(s.events, event)
			complete(nil)
		case <-ctx.Done():
			complete(ctx.Err())
		}
	}()
	close(s.held)
	return nil
}

func buildSourceStream(connector config.Connector) app.SourceStream {
	return func(ctx context.Context, startSession func(*checkpoint.Manager) app.BatchHandler) error {
		return postgres.RunEventStream(ctx, connector.Source, connector.Outbox, postgres.TransactionLimits{MaxRows: 10, MaxBytes: 65536}, relay.BuildRetryPolicy(),
			func(progress *checkpoint.Manager) postgres.EventHandler {
				handle := startSession(progress)
				return func(ctx context.Context, batch postgres.EventBatch) error {
					return handle(ctx, relay.TransactionRef{Connector: connector.Name, XID: batch.XID, EndLSN: uint64(batch.EndLSN)}, batch.Events)
				}
			})
	}
}

func TestShutdownSlotProgress(t *testing.T) {
	connector, batches := captureHistory(t, true)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	observer, err := pgx.Connect(ctx, connector.Source.DSN)
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Close(context.Background())
	checkSlot := func(want string) {
		t.Helper()
		var confirmed string
		for active := true; active; time.Sleep(10 * time.Millisecond) {
			if err := observer.QueryRow(ctx, "SELECT active, confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=$1", connector.Source.Slot).Scan(&active, &confirmed); err != nil {
				t.Fatal(err)
			}
		}
		if confirmed != want {
			t.Fatalf("slot confirmed %s, want %s", confirmed, want)
		}
	}
	// runHeldTransaction stops the connector while the marker is in flight.
	runHeldTransaction := func(drain time.Duration, release bool) (*heldSink, error) {
		t.Helper()
		sink := &heldSink{held: make(chan struct{}), release: make(chan struct{})}
		runCtx, stop := context.WithCancel(ctx)
		defer stop()
		done := make(chan error, 1)
		go func() {
			_, err := app.RunConnector(runCtx, connector.Name, buildSourceStream(connector), sink, relay.BuildRetryPolicy(),
				app.ShutdownLimits{Drain: drain, Cleanup: 10 * time.Second}, slog.New(slog.DiscardHandler))
			done <- err
		}()
		select {
		case <-sink.held:
		case err := <-done:
			t.Fatalf("connector ended early: %v", err)
		case <-ctx.Done():
			t.Fatal("marker did not arrive")
		}
		stop()
		if release {
			close(sink.release)
		}
		return sink, <-done
	}

	sink, err := runHeldTransaction(100*time.Millisecond, false)
	if !errors.Is(err, app.ErrDrainTimeout) || len(sink.events) != len(batches[0].Events) || !sink.closed {
		t.Fatalf("timed-out stop: %d events, closed %t, %v", len(sink.events), sink.closed, err)
	}
	checkSlot(batches[0].EndLSN.String())

	sink, err = runHeldTransaction(10*time.Second, true)
	if err != nil || len(sink.events) != 1 || sink.events[0].ID != markerID || !sink.closed {
		t.Fatalf("clean stop: %+v, closed %t, %v", sink.events, sink.closed, err)
	}
	checkSlot(batches[1].EndLSN.String())
}
