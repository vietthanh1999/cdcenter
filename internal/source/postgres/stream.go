package postgres

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
)

// statusInterval keeps idle slots moving soon after delivery completes.
const statusInterval = time.Second

// silenceLimit matches PostgreSQL's default wal_sender_timeout. Without it a
// half-open connection can look idle until TCP gives up, often after minutes.
const silenceLimit = time.Minute

type streamTiming struct{ status, silence time.Duration }

// ErrStaleSession means the checkpoint session was not started at the slot's
// current position. Create a new session from ReadSlotPosition.
var ErrStaleSession = errors.New("postgres: checkpoint session does not match the slot, start a new session")

// ReadStream delivers raw pgoutput frames in order from an existing slot.
// Verify the publication before starting. The handler owns its payload and
// must honor ctx. Once started, the replication session is closed on exit.
// While reading, it reports the session's candidate LSN to PostgreSQL every
// second and whenever the server asks. It is the only writer of the reported LSN.
// Keepalive positions count as progress only under ReadTransactions.
func (c *Connections) ReadStream(ctx context.Context, slot, publication string, progress *checkpoint.Manager, handle func(context.Context, pglogrepl.XLogData) error) error {
	if handle == nil || progress == nil || !isValidName(publication) {
		return errors.New("postgres: stream requires a publication name, checkpoint session and handler")
	}
	startup, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()
	confirmed, err := c.ReadSlotPosition(startup, slot)
	if err != nil {
		return formatSetupError(ctx, err)
	}
	start := uint64(confirmed)
	if progress.ReadProgress() != (checkpoint.Progress{ReadLSN: start, CandidateLSN: start, ReportedLSN: start}) {
		return ErrStaleSession
	}
	conn := c.replication
	// publication_names is a list of SQL identifiers inside a string literal.
	// Quote both layers to select exactly one publication, even with commas.
	pub, err := conn.EscapeString(pgx.Identifier{publication}.Sanitize())
	if err != nil {
		return errors.New("postgres: replication requires UTF8 and standard_conforming_strings=on")
	}

	// pglogrepl writes directly to the socket, including during keepalive
	// replies. Interrupt blocked writes as well as reads on cancellation.
	socket := conn.Conn()
	stop := context.AfterFunc(ctx, func() { _ = socket.Close() })
	defer func() {
		stop()
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = conn.Close(cleanup)
	}()
	err = pglogrepl.StartReplication(startup, conn, pgx.Identifier{slot}.Sanitize(), confirmed, pglogrepl.StartReplicationOptions{
		Mode:       pglogrepl.LogicalReplication,
		PluginArgs: []string{"proto_version '1'", "publication_names '" + pub + "'"},
	})
	if err != nil {
		return formatSetupError(ctx, formatStreamError(startup, "start", err))
	}
	return receiveFrames(ctx, conn, progress, streamTiming{status: statusInterval, silence: silenceLimit}, handle, c.handleKeepalive)
}

// receiveFrames owns all reads and writes after streaming starts. It reports
// progress between messages, so a slow handler also delays feedback. Time spent
// in the handler does not count as server silence. A non-nil handleKeepalive
// receives each keepalive position in wire order, before any requested reply.
func receiveFrames(ctx context.Context, conn *pgconn.PgConn, progress *checkpoint.Manager, timing streamTiming, handle func(context.Context, pglogrepl.XLogData) error, handleKeepalive func(pglogrepl.LSN) error) error {
	due := time.Now().Add(timing.status)
	received := time.Now()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !time.Now().Before(due) {
			silence := time.Since(received)
			if silence >= timing.silence {
				return fmt.Errorf("postgres: replication server stopped responding (%w)", ErrTransient)
			}
			if err := sendStatusFeedback(ctx, conn, progress, silence >= timing.silence/2); err != nil {
				return err
			}
			due = time.Now().Add(timing.status)
		}
		// A timeout keeps the session open and retains any partial message.
		receiveCtx, cancel := context.WithDeadline(ctx, due)
		msg, err := conn.ReceiveMessage(receiveCtx)
		cancel()
		if err != nil {
			if ctx.Err() == nil && pgconn.Timeout(err) {
				continue
			}
			return formatStreamError(ctx, "receive", err)
		}
		received = time.Now()
		switch m := msg.(type) {
		case *pgproto3.CopyData:
			frame, keepalive, err := parseFrame(m.Data)
			if err != nil {
				return err
			}
			if keepalive != nil && handleKeepalive != nil {
				if err := handleKeepalive(keepalive.ServerWALEnd); err != nil {
					return err
				}
			}
			if keepalive != nil && keepalive.ReplyRequested {
				if err := sendStatusFeedback(ctx, conn, progress, false); err != nil {
					return err
				}
				due = time.Now().Add(timing.status)
			}
			if frame != nil {
				if err := handle(ctx, *frame); err != nil {
					return err
				}
				received = time.Now()
			}
		case *pgproto3.ErrorResponse:
			return formatStreamError(ctx, "receive", pgconn.ErrorResponseToPgError(m))
		case *pgproto3.NoticeResponse, *pgproto3.ParameterStatus:
			continue
		case *pgproto3.CopyDone, *pgproto3.CommandComplete:
			// A server shutting down ends the stream without an error response.
			return fmt.Errorf("postgres: server ended replication stream (%w)", ErrTransient)
		default:
			return fmt.Errorf("postgres: unexpected replication message %T", msg)
		}
	}
}

// sendStatusFeedback reports the candidate LSN. Received WAL and the WAL end of a
// data frame are not acknowledgments, so neither may reach PostgreSQL as progress.
func sendStatusFeedback(ctx context.Context, conn *pgconn.PgConn, progress *checkpoint.Manager, requestReply bool) error {
	report := progress.BuildProgressReport()
	safe := pglogrepl.LSN(report.GetLSN())
	err := pglogrepl.SendStandbyStatusUpdate(ctx, conn, pglogrepl.StandbyStatusUpdate{
		WALWritePosition: safe, WALFlushPosition: safe, WALApplyPosition: safe,
		ReplyRequested: requestReply,
	})
	if err != nil {
		return formatStreamError(ctx, "status update", err)
	}
	return progress.UpdateReportedLSN(report)
}

func parseFrame(data []byte) (*pglogrepl.XLogData, *pglogrepl.PrimaryKeepaliveMessage, error) {
	if len(data) == 0 {
		return nil, nil, errors.New("postgres: empty replication frame")
	}
	switch data[0] {
	case pglogrepl.PrimaryKeepaliveMessageByteID:
		k, err := pglogrepl.ParsePrimaryKeepaliveMessage(data[1:])
		if err != nil {
			return nil, nil, errors.New("postgres: invalid keepalive")
		}
		return nil, &k, nil
	case pglogrepl.XLogDataByteID:
		frame, err := pglogrepl.ParseXLogData(data[1:])
		if err != nil || len(frame.WALData) == 0 {
			return nil, nil, errors.New("postgres: invalid WAL frame")
		}
		// pgconn reuses the receive buffer on the next read.
		frame.WALData = bytes.Clone(frame.WALData)
		return &frame, nil, nil
	default:
		return nil, nil, errors.New("postgres: unknown replication frame")
	}
}

func formatStreamError(ctx context.Context, stage string, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return formatConnectionLoss(fmt.Errorf("postgres: replication %s failed (SQLSTATE %s)", stage, pgErr.Code), err)
	}
	return formatConnectionLoss(fmt.Errorf("postgres: replication %s failed", stage), err)
}
