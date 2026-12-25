package postgres

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
)

// openFakeStream connects the receive loop to an in-memory server. Pipe writes
// are synchronous, so a completed read proves that the client sent a status.
func openFakeStream(t *testing.T) (*pgconn.PgConn, net.Conn) {
	t.Helper()
	client, server := net.Pipe()
	cfg, err := pgconn.ParseConfig("postgres://test@localhost/test?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := pgconn.Construct(&pgconn.HijackedConn{Conn: client, Config: cfg})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
	if err := server.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return conn, server
}

func startFrames(t *testing.T, conn *pgconn.PgConn, progress *checkpoint.Manager, timing streamTiming, handle func(context.Context, pglogrepl.XLogData) error) <-chan error {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- receiveFrames(ctx, conn, progress, timing, handle, nil) }()
	return done
}

func encodeFrame(data []byte) []byte {
	frame := binary.BigEndian.AppendUint32([]byte{'d'}, uint32(len(data)+4))
	return append(frame, data...)
}

func writeFrame(t *testing.T, server net.Conn, frame []byte) {
	t.Helper()
	if _, err := server.Write(frame); err != nil {
		t.Fatal(err)
	}
}

func expectStatus(t *testing.T, server net.Conn, want uint64) {
	t.Helper()
	status := make([]byte, 5+34)
	if _, err := io.ReadFull(server, status); err != nil {
		t.Fatal(err)
	}
	if status[0] != 'd' || status[5] != 'r' {
		t.Fatalf("unexpected message %x", status)
	}
	for _, offset := range []int{6, 14, 22} {
		if got := binary.BigEndian.Uint64(status[offset:]); got != want {
			t.Fatalf("status LSN = %d, want %d", got, want)
		}
	}
}

func discardFrame(context.Context, pglogrepl.XLogData) error { return nil }

func TestServerRequestReceivesPromptStatus(t *testing.T) {
	conn, server := openFakeStream(t)
	progress := checkpoint.StartSession(100)
	// Only the server request can trigger a status within the test deadline.
	startFrames(t, conn, progress, streamTiming{status: time.Hour, silence: time.Hour}, discardFrame)
	keepalive := make([]byte, 18)
	keepalive[0] = 'k'
	binary.BigEndian.PutUint64(keepalive[1:], 500) // Not progress without a transaction reader.
	keepalive[17] = 1
	writeFrame(t, server, encodeFrame(keepalive))
	expectStatus(t, server, 100)
	if err := progress.UpdateReadLSN(150); err != nil {
		t.Fatal(err)
	}
	if err := progress.UpdateCandidateLSN(120); err != nil {
		t.Fatal(err)
	}
	writeFrame(t, server, encodeFrame(keepalive))
	expectStatus(t, server, 120)
}

func TestIdleStreamSendsPeriodicStatus(t *testing.T) {
	conn, server := openFakeStream(t)
	progress := checkpoint.StartSession(100)
	startFrames(t, conn, progress, streamTiming{status: 5 * time.Millisecond, silence: time.Hour}, discardFrame)
	expectStatus(t, server, 100)
	expectStatus(t, server, 100)
	if err := progress.UpdateReadLSN(150); err != nil {
		t.Fatal(err)
	}
	expectStatus(t, server, 100)
	if err := progress.UpdateCandidateLSN(120); err != nil {
		t.Fatal(err)
	}
	// One status can already be in flight with the previous candidate.
	if _, err := io.ReadFull(server, make([]byte, 39)); err != nil {
		t.Fatal(err)
	}
	expectStatus(t, server, 120)
	expectStatus(t, server, 120)
	if got := progress.ReadProgress().ReportedLSN; got != 120 {
		t.Fatalf("reported LSN = %d, want 120", got)
	}
}

func TestStatusPreservesPartialFrame(t *testing.T) {
	conn, server := openFakeStream(t)
	received := make(chan string, 1)
	startFrames(t, conn, checkpoint.StartSession(100), streamTiming{status: 5 * time.Millisecond, silence: time.Hour}, func(_ context.Context, frame pglogrepl.XLogData) error {
		received <- string(frame.WALData)
		return nil
	})
	data := append([]byte{'w'}, make([]byte, 24)...)
	message := encodeFrame(append(data, "payload"...))
	// Status updates interrupt reads inside the header and inside the body.
	for _, part := range [][]byte{message[:3], message[3:20], message[20:]} {
		writeFrame(t, server, part)
		expectStatus(t, server, 100)
		expectStatus(t, server, 100)
	}
	if got := <-received; got != "payload" {
		t.Fatalf("payload = %q", got)
	}
}

func TestFailedStatusKeepsReportedPosition(t *testing.T) {
	conn, server := openFakeStream(t)
	progress := checkpoint.StartSession(100)
	if err := progress.UpdateReadLSN(120); err != nil {
		t.Fatal(err)
	}
	if err := progress.UpdateCandidateLSN(120); err != nil {
		t.Fatal(err)
	}
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	if err := sendStatusFeedback(t.Context(), conn, progress, false); err == nil {
		t.Fatal("expected a write failure")
	}
	if got := progress.ReadProgress(); got.ReportedLSN != 100 || got.CandidateLSN != 120 {
		t.Fatalf("progress changed after failure: %+v", got)
	}
}

func TestCancellationStopsIdleStream(t *testing.T) {
	conn, _ := openFakeStream(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	err := receiveFrames(ctx, conn, checkpoint.StartSession(100), streamTiming{status: time.Hour, silence: time.Hour}, discardFrame, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want deadline exceeded", err)
	}
}

func TestSilentServerLosesConnection(t *testing.T) {
	conn, server := openFakeStream(t)
	handled := make(chan struct{})
	timing := streamTiming{status: 5 * time.Millisecond, silence: 100 * time.Millisecond}
	done := startFrames(t, conn, checkpoint.StartSession(100), timing, func(context.Context, pglogrepl.XLogData) error {
		// A handler slower than the limit is not server silence.
		time.Sleep(2 * timing.silence)
		close(handled)
		return nil
	})
	writeFrame(t, server, encodeFrame(append([]byte{'w'}, make([]byte, 25)...)))
	<-handled
	requested := false
	status := make([]byte, 39)
	for {
		if _, err := io.ReadFull(server, status); err != nil {
			break
		}
		requested = requested || status[38] == 1
		select {
		case err := <-done:
			if !errors.Is(err, ErrTransient) || !requested {
				t.Fatalf("error %v, reply requested %t", err, requested)
			}
			return
		default:
		}
		if err := server.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	if err := <-done; !errors.Is(err, ErrTransient) || !requested {
		t.Fatalf("error %v, reply requested %t", err, requested)
	}
}

func TestKeepalivePrecedesReply(t *testing.T) {
	conn, server := openFakeStream(t)
	progress := checkpoint.StartSession(100)
	progress.SetIdleHandler(func(idleLSN, _ uint64) error { return progress.UpdateCandidateLSN(idleLSN) })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		_ = receiveFrames(ctx, conn, progress, streamTiming{status: time.Hour, silence: time.Hour}, discardFrame, func(position pglogrepl.LSN) error {
			return progress.SubmitIdlePosition(uint64(position), 0)
		})
	}()
	keepalive := make([]byte, 18)
	keepalive[0] = 'k'
	binary.BigEndian.PutUint64(keepalive[1:], 500)
	keepalive[17] = 1
	writeFrame(t, server, encodeFrame(keepalive))
	expectStatus(t, server, 500)
}
