//go:build integration

package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
)

// startTableWriter commits to a table outside the publication until the
// returned function is called. Call it before ctx ends.
func startTableWriter(t *testing.T, ctx context.Context, f *recoveryFixture) func() {
	t.Helper()
	conn, err := pgx.Connect(ctx, f.source.DSN)
	if err != nil {
		t.Fatal(err)
	}
	table := pgx.Identifier{f.source.Slot + "_noise"}.Sanitize()
	if _, err := conn.Exec(ctx, "CREATE TABLE "+table+" (id int)"); err != nil {
		t.Fatal(err)
	}
	writeCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		for writeCtx.Err() == nil {
			if _, err := conn.Exec(ctx, "INSERT INTO "+table+" SELECT generate_series(1, 20)"); err != nil {
				done <- err
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
		done <- nil
	}()
	return func() {
		stop()
		if err := <-done; err != nil {
			t.Errorf("unrelated writes: %v", err)
		}
		if _, err := conn.Exec(context.Background(), "DROP TABLE "+table); err != nil {
			t.Error(err)
		}
		_ = conn.Close(context.Background())
	}
}

func readServerLSN(t *testing.T, ctx context.Context, f *recoveryFixture) pglogrepl.LSN {
	t.Helper()
	var text string
	if err := f.observer.sql.QueryRow(ctx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&text); err != nil {
		t.Fatal(err)
	}
	lsn, err := pglogrepl.ParseLSN(text)
	if err != nil {
		t.Fatal(err)
	}
	return lsn
}

func TestIdleSlotFollowsUnrelatedWrites(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	f := createRecoveryFixture(t, ctx)
	defer startTableWriter(t, ctx, f)()
	streamCtx, stop := context.WithCancel(ctx)
	defer stop()
	sessions := make(chan *recoverySession, 10)
	done := f.startStream(streamCtx, startRecoverySession(sessions))
	session := receiveValue(t, ctx, sessions)
	// Each round needs the slot to pass WAL written after the previous one.
	for range 3 {
		waitForConfirmedLSN(t, ctx, f.observer, f.source.Slot, readServerLSN(t, ctx, f))
	}
	if len(session.batches) != 0 || len(f.retries) != 0 {
		t.Fatalf("%d batches and %d retries on an idle outbox", len(session.batches), len(f.retries))
	}
	stop()
	if err := receiveValue(t, ctx, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("stream ended with %v", err)
	}
}

func TestHeldDeliveryBlocksIdleAdvance(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	f := createRecoveryFixture(t, ctx)
	defer startTableWriter(t, ctx, f)()
	streamCtx, stop := context.WithCancel(ctx)
	defer stop()
	sessions := make(chan *recoverySession, 10)
	done := f.startStream(streamCtx, startRecoverySession(sessions))
	session := receiveValue(t, ctx, sessions)
	f.insertEvent(t, ctx, "Held")
	held := receiveValue(t, ctx, session.batches)
	// ReadLSN moves only with keepalives here, so passing this position proves
	// that later keepalives arrived. The statuses then report the candidate.
	later := readServerLSN(t, ctx, f)
	for session.progress.ReadProgress().ReadLSN < uint64(later) {
		if ctx.Err() != nil {
			t.Fatal("no later keepalive arrived")
		}
		time.Sleep(10 * time.Millisecond)
	}
	waitForStatusReplies(t, ctx, f.observer, f.source.Slot, 2)
	if got := readConfirmedLSN(t, ctx, f.observer, f.source.Slot); got >= held.EndLSN {
		t.Fatalf("slot moved to %s past the held transaction ending at %s", got, held.EndLSN)
	}
	session.applyBatch(t, held)
	waitForConfirmedLSN(t, ctx, f.observer, f.source.Slot, later)
	stop()
	if err := receiveValue(t, ctx, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("stream ended with %v", err)
	}
}

func TestOpenTransactionSurvivesIdleAdvance(t *testing.T) {
	for _, reconnect := range []bool{false, true} {
		name := "same session"
		if reconnect {
			name = "after reconnect"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			f := createRecoveryFixture(t, ctx)
			defer startTableWriter(t, ctx, f)()
			disconnected, resume := make(chan struct{}, 1000), make(chan struct{})
			f.beforeRetry = func(error) {
				disconnected <- struct{}{}
				select {
				case <-resume:
				case <-ctx.Done():
				}
			}
			writer, err := pgx.Connect(ctx, f.source.DSN)
			if err != nil {
				t.Fatal(err)
			}
			defer writer.Close(context.Background())
			tx, err := writer.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, `INSERT INTO public.outbox_events
 (id, aggregate_type, aggregate_id, event_type, event_version, payload)
 VALUES (gen_random_uuid(), 'order', $1, 'Open', 1, '{}')`, f.source.Slot); err != nil {
				t.Fatal(err)
			}
			inserted := readServerLSN(t, ctx, f)

			streamCtx, stop := context.WithCancel(ctx)
			defer stop()
			sessions := make(chan *recoverySession, 10)
			done := f.startStream(streamCtx, startRecoverySession(sessions))
			session := receiveValue(t, ctx, sessions)
			// The slot is now past the row's own WAL record.
			waitForConfirmedLSN(t, ctx, f.observer, f.source.Slot, inserted)
			if reconnect {
				f.closeServerSession(t, ctx)
				receiveValue(t, ctx, disconnected)
				waitForInactiveSlot(t, ctx, f)
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			close(resume)
			if reconnect {
				session = receiveValue(t, ctx, sessions)
				if session.progress.ReadProgress().CandidateLSN < uint64(inserted) {
					t.Fatal("the new session started before the open insert")
				}
			}
			batch := receiveValue(t, ctx, session.batches)
			if len(batch.Events) != 1 || batch.Events[0].EventType != "Open" {
				t.Fatalf("received %+v", batch)
			}
			session.applyBatch(t, batch)
			waitForConfirmedLSN(t, ctx, f.observer, f.source.Slot, batch.EndLSN)
			stop()
			if err := receiveValue(t, ctx, done); !errors.Is(err, context.Canceled) {
				t.Fatalf("stream ended with %v", err)
			}
		})
	}
}
