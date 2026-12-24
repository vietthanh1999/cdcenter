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

// ErrStaleSession means the checkpoint session was not started at the slot's
// current position. Create a new session from ReadSlotPosition.
var ErrStaleSession = errors.New("postgres: checkpoint session does not match the slot, start a new session")

// ReadStream delivers raw pgoutput frames in order from an existing slot.
// Verify the publication before starting. The handler owns its payload and
// must honor ctx. Once started, the replication session is closed on exit.
// While reading, it reports the session's candidate LSN to PostgreSQL every
// second and whenever the server asks. It is the only writer of the reported LSN.
func (c *Connections) ReadStream(ctx context.Context, slot, publication string, progress *checkpoint.Manager, handle func(context.Context, pglogrepl.XLogData) error) error {
	if handle == nil || progress == nil || !isValidName(publication) {
		return errors.New("postgres: stream requires a publication name, checkpoint session and handler")
	}
	confirmed, err := c.ReadSlotPosition(ctx, slot)
	if err != nil {
		return err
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
	err = pglogrepl.StartReplication(ctx, conn, pgx.Identifier{slot}.Sanitize(), confirmed, pglogrepl.StartReplicationOptions{
		Mode:       pglogrepl.LogicalReplication,
		PluginArgs: []string{"proto_version '1'", "publication_names '" + pub + "'"},
	})
	if err != nil {
		return formatStreamError(ctx, "start", err)
	}

	return receiveFrames(ctx, conn, progress, statusInterval, handle)
}

// receiveFrames owns all reads and writes after streaming starts. It reports
// progress between messages, so a slow handler also delays feedback.
func receiveFrames(ctx context.Context, conn *pgconn.PgConn, progress *checkpoint.Manager, interval time.Duration, handle func(context.Context, pglogrepl.XLogData) error) error {
	due := time.Now().Add(interval)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !time.Now().Before(due) {
			if err := sendStatusFeedback(ctx, conn, progress); err != nil {
				return err
			}
			due = time.Now().Add(interval)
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
		switch m := msg.(type) {
		case *pgproto3.CopyData:
			frame, reply, err := parseFrame(m.Data)
			if err != nil {
				return err
			}
			if reply {
				if err := sendStatusFeedback(ctx, conn, progress); err != nil {
					return err
				}
				due = time.Now().Add(interval)
			}
			if frame != nil {
				if err := handle(ctx, *frame); err != nil {
					return err
				}
			}
		case *pgproto3.ErrorResponse:
			return formatStreamError(ctx, "receive", pgconn.ErrorResponseToPgError(m))
		case *pgproto3.NoticeResponse, *pgproto3.ParameterStatus:
			continue
		case *pgproto3.CopyDone:
			return errors.New("postgres: server ended replication stream")
		default:
			return fmt.Errorf("postgres: unexpected replication message %T", msg)
		}
	}
}

// sendStatusFeedback reports the candidate LSN. Received WAL and the server's
// WAL end are not acknowledgments, so neither may reach PostgreSQL as progress.
func sendStatusFeedback(ctx context.Context, conn *pgconn.PgConn, progress *checkpoint.Manager) error {
	report := progress.BuildProgressReport()
	safe := pglogrepl.LSN(report.GetLSN())
	err := pglogrepl.SendStandbyStatusUpdate(ctx, conn, pglogrepl.StandbyStatusUpdate{
		WALWritePosition: safe, WALFlushPosition: safe, WALApplyPosition: safe,
	})
	if err != nil {
		return formatStreamError(ctx, "status update", err)
	}
	return progress.UpdateReportedLSN(report)
}

func parseFrame(data []byte) (*pglogrepl.XLogData, bool, error) {
	if len(data) == 0 {
		return nil, false, errors.New("postgres: empty replication frame")
	}
	switch data[0] {
	case pglogrepl.PrimaryKeepaliveMessageByteID:
		k, err := pglogrepl.ParsePrimaryKeepaliveMessage(data[1:])
		if err != nil {
			return nil, false, errors.New("postgres: invalid keepalive")
		}
		return nil, k.ReplyRequested, nil
	case pglogrepl.XLogDataByteID:
		frame, err := pglogrepl.ParseXLogData(data[1:])
		if err != nil || len(frame.WALData) == 0 {
			return nil, false, errors.New("postgres: invalid WAL frame")
		}
		// pgconn reuses the receive buffer on the next read.
		frame.WALData = bytes.Clone(frame.WALData)
		return &frame, false, nil
	default:
		return nil, false, errors.New("postgres: unknown replication frame")
	}
}

func formatStreamError(ctx context.Context, stage string, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return fmt.Errorf("postgres: replication %s failed (SQLSTATE %s)", stage, pgErr.Code)
	}
	return fmt.Errorf("postgres: replication %s failed", stage)
}
