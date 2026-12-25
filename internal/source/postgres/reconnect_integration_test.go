//go:build integration

package postgres

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/relay"
)

type streamRetry struct {
	cause error
	delay time.Duration
}

// recoveryFixture runs one stream against its own slot and publication.
type recoveryFixture struct {
	observer *Connections
	source   config.Source
	fields   config.Outbox
	start    pglogrepl.LSN
	retries  chan streamRetry
	// beforeRetry runs while the stream is disconnected.
	beforeRetry func(cause error)
}

func createRecoveryFixture(t *testing.T, ctx context.Context) *recoveryFixture {
	t.Helper()
	t.Setenv("POSTGRES_DSN", getComposeDSN(t))
	cfg, err := config.LoadConfig("../../../configs/example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	connector := cfg.Connectors[0]
	_, connector.Source.Publication = openPublicationSession(t)
	observer, slot := openSlotSession(t)
	connector.Source.Slot = slot
	if err := observer.EnsurePublication(ctx, connector.Source.Publication, connector.Source.Table); err != nil {
		t.Fatal(err)
	}
	start, err := observer.EnsureSlot(ctx, slot)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := observer.sql.Exec(context.Background(), "DELETE FROM public.outbox_events WHERE aggregate_id=$1", slot); err != nil {
			t.Error(err)
		}
	})
	return &recoveryFixture{observer: observer, source: connector.Source, fields: connector.Outbox, start: start, retries: make(chan streamRetry, 1000)}
}

func (f *recoveryFixture) insertEvent(t *testing.T, ctx context.Context, kind string) {
	t.Helper()
	_, err := f.observer.sql.Exec(ctx, `INSERT INTO public.outbox_events
 (id, aggregate_type, aggregate_id, event_type, event_version, payload)
 VALUES (gen_random_uuid(), 'order', $1, $2, 1, '{}')`, f.source.Slot, kind)
	if err != nil {
		t.Fatal(err)
	}
}

func (f *recoveryFixture) startStream(ctx context.Context, startSession func(*checkpoint.Manager) EventHandler) <-chan error {
	policy := relay.RetryPolicy{InitialDelay: 10 * time.Millisecond, MaxDelay: 50 * time.Millisecond, OnRetry: func(cause error, delay time.Duration) {
		if f.beforeRetry != nil {
			f.beforeRetry(cause)
		}
		f.retries <- streamRetry{cause, delay}
	}}
	done := make(chan error, 1)
	go func() {
		done <- RunEventStream(ctx, f.source, f.fields, TransactionLimits{MaxRows: 10, MaxBytes: 4096}, policy, startSession)
	}()
	return done
}

// closeServerSession ends the active stream from the server side.
func (f *recoveryFixture) closeServerSession(t *testing.T, ctx context.Context) {
	t.Helper()
	for {
		var closed bool
		if err := f.observer.sql.QueryRow(ctx, `SELECT count(pg_terminate_backend(active_pid))>0
 FROM pg_replication_slots WHERE slot_name=$1 AND active`, f.source.Slot).Scan(&closed); err != nil {
			t.Fatal(err)
		}
		if closed {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func receiveValue[T any](t *testing.T, ctx context.Context, values <-chan T) T {
	t.Helper()
	select {
	case value := <-values:
		return value
	case <-ctx.Done():
		t.Fatal("timed out waiting for the stream")
		panic("unreachable")
	}
}

// A session keeps the coordinator of one connection, as asynchronous callbacks would.
type recoverySession struct {
	progress    *checkpoint.Manager
	coordinator *relay.Coordinator
	batches     chan EventBatch
}

func (s *recoverySession) applyBatch(t *testing.T, batch EventBatch) {
	t.Helper()
	ref := relay.TransactionRef{Connector: "test", XID: batch.XID, EndLSN: uint64(batch.EndLSN)}
	for i := range batch.Events {
		if err := s.coordinator.ApplyDeliveryResult(relay.DeliveryResult{Transaction: ref, Index: i}); err != nil {
			t.Fatal(err)
		}
	}
}

func startRecoverySession(sessions chan<- *recoverySession) func(*checkpoint.Manager) EventHandler {
	return func(progress *checkpoint.Manager) EventHandler {
		s := &recoverySession{progress: progress, coordinator: relay.StartCoordinator("test", progress), batches: make(chan EventBatch, 10)}
		sessions <- s
		return func(_ context.Context, batch EventBatch) error {
			ref := relay.TransactionRef{Connector: "test", XID: batch.XID, EndLSN: uint64(batch.EndLSN)}
			if err := s.coordinator.RegisterTransaction(ref, len(batch.Events)); err != nil {
				return err
			}
			s.batches <- batch
			return nil
		}
	}
}

func TestStreamResumesAfterDisconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	f := createRecoveryFixture(t, ctx)
	// The gate keeps the stream disconnected until the test wrote event 3.
	disconnected, resume := make(chan struct{}, 100), make(chan struct{})
	f.beforeRetry = func(error) {
		disconnected <- struct{}{}
		select {
		case <-resume:
		case <-ctx.Done():
		}
	}
	streamCtx, stop := context.WithCancel(ctx)
	defer stop()
	sessions := make(chan *recoverySession, 10)
	done := f.startStream(streamCtx, startRecoverySession(sessions))

	first := receiveValue(t, ctx, sessions)
	f.insertEvent(t, ctx, "One")
	one := receiveValue(t, ctx, first.batches)
	first.applyBatch(t, one)
	waitForConfirmedLSN(t, ctx, f.observer, f.source.Slot, one.EndLSN)
	f.insertEvent(t, ctx, "Two")
	held := receiveValue(t, ctx, first.batches)
	// Nothing can move the slot past the held event from here on.
	safe := first.progress.ReadProgress().CandidateLSN
	if safe < uint64(one.EndLSN) || safe >= uint64(held.EndLSN) {
		t.Fatalf("candidate %d outside %s and %s", safe, one.EndLSN, held.EndLSN)
	}

	f.closeServerSession(t, ctx)
	receiveValue(t, ctx, disconnected)
	f.insertEvent(t, ctx, "Three")
	close(resume)

	second := receiveValue(t, ctx, sessions)
	if got := second.progress.ReadProgress().CandidateLSN; got < uint64(one.EndLSN) || got > safe {
		t.Fatalf("resumed at %d, want %s to %d", got, one.EndLSN, safe)
	}
	resumed := second.progress.ReadProgress().CandidateLSN
	two, three := receiveValue(t, ctx, second.batches), receiveValue(t, ctx, second.batches)
	if two.EndLSN != held.EndLSN || two.Events[0].ID != held.Events[0].ID || three.Events[0].EventType != "Three" {
		t.Fatalf("resumed with %+v then %+v", two, three)
	}
	// The old connection's callback arrives only now.
	first.applyBatch(t, held)
	if got := first.progress.ReadProgress().CandidateLSN; got != uint64(held.EndLSN) {
		t.Fatalf("old session candidate %d", got)
	}
	waitForStatusReplies(t, ctx, f.observer, f.source.Slot, 2)
	if got := second.progress.ReadProgress().CandidateLSN; got < resumed || got >= uint64(two.EndLSN) {
		t.Fatalf("late result moved the new session to %d", got)
	}
	if got := readConfirmedLSN(t, ctx, f.observer, f.source.Slot); got >= two.EndLSN {
		t.Fatalf("late result moved the slot to %s", got)
	}
	second.applyBatch(t, two)
	second.applyBatch(t, three)
	waitForConfirmedLSN(t, ctx, f.observer, f.source.Slot, three.EndLSN)
	stop()
	if err := receiveValue(t, ctx, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("stream ended with %v", err)
	}
	waitForInactiveSlot(t, ctx, f)
	if got := readConfirmedLSN(t, ctx, f.observer, f.source.Slot); got < three.EndLSN {
		t.Fatalf("slot moved back to %s from %s", got, three.EndLSN)
	}
}

func TestReconnectRejectsChangedServerState(t *testing.T) {
	for _, tc := range []struct {
		name, change string
		want         error
	}{
		{"slot dropped", "SELECT pg_drop_replication_slot($1)", ErrSlotMissing},
		{"slot advanced", "SELECT pg_replication_slot_advance($1, pg_current_wal_flush_lsn())", ErrSlotAdvanced},
		{"publication dropped", "", ErrPublicationMissing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			f := createRecoveryFixture(t, ctx)
			disconnected, resume := make(chan struct{}, 100), make(chan struct{})
			f.beforeRetry = func(error) {
				disconnected <- struct{}{}
				select {
				case <-resume:
				case <-ctx.Done():
				}
			}
			sessions := make(chan *recoverySession, 10)
			done := f.startStream(ctx, startRecoverySession(sessions))
			session := receiveValue(t, ctx, sessions)
			f.insertEvent(t, ctx, "Held")
			receiveValue(t, ctx, session.batches)
			f.closeServerSession(t, ctx)
			receiveValue(t, ctx, disconnected)
			waitForInactiveSlot(t, ctx, f)
			var err error
			if tc.change != "" {
				_, err = f.observer.sql.Exec(ctx, tc.change, f.source.Slot)
			} else {
				_, err = f.observer.sql.Exec(ctx, fmt.Sprintf("DROP PUBLICATION %q", f.source.Publication))
			}
			if err != nil {
				t.Fatal(err)
			}
			close(resume)
			if err := receiveValue(t, ctx, done); !errors.Is(err, tc.want) {
				t.Fatalf("stream ended with %v, want %v", err, tc.want)
			}
			if len(sessions) != 0 {
				t.Fatal("started a session on changed server state")
			}
			var slots, publications int
			if err := f.observer.sql.QueryRow(ctx, `SELECT
 (SELECT count(*) FROM pg_replication_slots WHERE slot_name=$1),
 (SELECT count(*) FROM pg_publication WHERE pubname=$2)`, f.source.Slot, f.source.Publication).Scan(&slots, &publications); err != nil {
				t.Fatal(err)
			}
			if (slots == 0) != (tc.want == ErrSlotMissing) || (publications == 0) != (tc.want == ErrPublicationMissing) {
				t.Fatalf("recovery left %d slots and %d publications", slots, publications)
			}
		})
	}
}

func waitForInactiveSlot(t *testing.T, ctx context.Context, f *recoveryFixture) {
	t.Helper()
	waitForReleasedSlot(t, ctx, f.observer, f.source.Slot)
}

func waitForReleasedSlot(t *testing.T, ctx context.Context, c *Connections, slot string) {
	t.Helper()
	for active := true; active; time.Sleep(10 * time.Millisecond) {
		if err := c.sql.QueryRow(ctx, "SELECT active FROM pg_replication_slots WHERE slot_name=$1", slot).Scan(&active); err != nil {
			t.Fatal(err)
		}
	}
}

func TestOccupiedSlotRetriesUntilReleased(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	f := createRecoveryFixture(t, ctx)
	other, err := OpenSessions(ctx, f.source.DSN)
	if err != nil {
		t.Fatal(err)
	}
	defer other.CloseSessions(context.Background())
	if err := pglogrepl.StartReplication(ctx, other.replication, f.source.Slot, f.start, pglogrepl.StartReplicationOptions{
		PluginArgs: []string{"proto_version '1'", fmt.Sprintf("publication_names '%s'", f.source.Publication)},
	}); err != nil {
		t.Fatal(err)
	}
	streamCtx, stop := context.WithCancel(ctx)
	defer stop()
	sessions := make(chan *recoverySession, 10)
	done := f.startStream(streamCtx, startRecoverySession(sessions))
	for range 3 {
		if retry := receiveValue(t, ctx, f.retries); !errors.Is(retry.cause, ErrTransient) {
			t.Fatalf("retried %v", retry.cause)
		}
	}
	if len(sessions) != 0 {
		t.Fatal("started a session on an occupied slot")
	}
	if err := other.CloseSessions(ctx); err != nil {
		t.Fatal(err)
	}
	session := receiveValue(t, ctx, sessions)
	f.insertEvent(t, ctx, "Released")
	receiveValue(t, ctx, session.batches)
	// A session that outlives the maximum delay restarts the backoff.
	for len(f.retries) > 0 {
		<-f.retries
	}
	time.Sleep(60 * time.Millisecond)
	f.closeServerSession(t, ctx)
	if retry := receiveValue(t, ctx, f.retries); retry.delay > 10*time.Millisecond {
		t.Fatalf("waited %s after a sustained session", retry.delay)
	}
	stop()
	if err := receiveValue(t, ctx, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("stream ended with %v", err)
	}
	waitForInactiveSlot(t, ctx, f)
}

func TestPermanentFailuresStopStream(t *testing.T) {
	handlerErr := fmt.Errorf("handler: %w", ErrTransient) // Even a transient cause belongs to the handler.
	for _, tc := range []struct {
		name     string
		change   func(*testing.T, *recoveryFixture)
		want     error
		sessions int
	}{
		{"wrong password", func(t *testing.T, f *recoveryFixture) {
			dsn, err := url.Parse(f.source.DSN)
			if err != nil {
				t.Fatal(err)
			}
			dsn.User = url.UserPassword(dsn.User.Username(), "wrong")
			f.source.DSN = dsn.String()
		}, nil, 0},
		{"handler error", func(*testing.T, *recoveryFixture) {}, handlerErr, 1},
		{"invalid data", func(_ *testing.T, f *recoveryFixture) { f.fields.ID = "aggregate_id" }, nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			f := createRecoveryFixture(t, ctx)
			tc.change(t, f)
			f.insertEvent(t, ctx, "Failing")
			sessions := 0
			err := receiveValue(t, ctx, f.startStream(ctx, func(*checkpoint.Manager) EventHandler {
				sessions++
				return func(context.Context, EventBatch) error { return handlerErr }
			}))
			if err == nil || ctx.Err() != nil || tc.want != nil && !errors.Is(err, tc.want) || tc.want == nil && errors.Is(err, ErrTransient) {
				t.Fatalf("stream ended with %v", err)
			}
			if sessions != tc.sessions || len(f.retries) != 0 {
				t.Fatalf("%d sessions and %d retries after %v", sessions, len(f.retries), err)
			}
			waitForInactiveSlot(t, ctx, f)
		})
	}
}
