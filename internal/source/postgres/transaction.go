package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
	"github.com/vietthanh1999/cdconnector/internal/config"
)

// TransactionLimits bounds retained mapped values and the number of row
// descriptors independently. It does not limit the size of an incoming frame.
type TransactionLimits struct {
	MaxRows  int
	MaxBytes int64
}

// Transaction contains one committed batch in source order. EndLSN is a
// candidate for later acknowledgment, never an instruction to advance the slot.
type Transaction struct {
	XID        uint32
	EndLSN     pglogrepl.LSN
	CommitTime time.Time
	Rows       []OutboxRow
}

// ErrTransactionLimit stops the stream without releasing a partial batch.
var ErrTransactionLimit = errors.New("postgres: outbox transaction exceeds configured limits")

// ReadTransactions delivers nonempty committed batches synchronously. The
// handler owns each batch and must honor cancellation. Returning an error stops
// the reader. At each COMMIT the read LSN reaches the transaction end before
// handle runs, so the handler can register the batch with the ACK coordinator.
// Between transactions, keepalive positions go to that coordinator as well. See
// docs/adr/0008-idle-slot-advance.md before changing when that happens.
func (c *Connections) ReadTransactions(ctx context.Context, source config.Source, fields config.Outbox, limits TransactionLimits, progress *checkpoint.Manager, handle func(context.Context, Transaction) error) error {
	if limits.MaxRows <= 0 || limits.MaxBytes <= 0 {
		return errors.New("postgres: transaction row and byte limits must be positive")
	}
	if handle == nil {
		return errors.New("postgres: missing transaction handler")
	}

	// The buffer belongs to this stream only. Any exit discards the pending
	// transaction and a reconnect starts from the slot's confirmed position.
	buffer := transactionBuffer{limits: limits}
	var delivered uint64 // End LSN of the latest batch passed to handle.
	c.handleKeepalive = func(position pglogrepl.LSN) error {
		return buffer.submitIdlePosition(progress, position, delivered)
	}
	defer func() { c.handleKeepalive = nil }()
	return c.ReadMappedOutbox(ctx, source, fields, progress, func(ctx context.Context, msg MappedMessage) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		tx, err := buffer.consumeMessage(msg)
		if err != nil {
			return err
		}
		if msg.Commit != nil {
			if err := progress.UpdateReadLSN(uint64(msg.Commit.TransactionEndLSN)); err != nil {
				return err
			}
		}
		if tx == nil {
			return nil
		}
		delivered = uint64(tx.EndLSN)
		return handle(ctx, *tx)
	})
}

// submitIdlePosition skips keepalives received inside a transaction. The next
// keepalive after its commit offers a position again.
func (b *transactionBuffer) submitIdlePosition(progress *checkpoint.Manager, position pglogrepl.LSN, delivered uint64) error {
	if b.begin != nil {
		return nil
	}
	return progress.SubmitIdlePosition(uint64(position), delivered)
}

type transactionBuffer struct {
	limits TransactionLimits
	begin  *pglogrepl.BeginMessage
	rows   []OutboxRow
	bytes  int64
}

func (b *transactionBuffer) consumeMessage(msg MappedMessage) (*Transaction, error) {
	switch {
	case msg.Begin != nil && b.begin == nil:
		b.begin = msg.Begin
	case msg.Insert != nil && b.begin != nil:
		size := msg.Insert.countValueBytes()
		if len(b.rows) >= b.limits.MaxRows || size > b.limits.MaxBytes-b.bytes {
			b.resetBuffer()
			return nil, ErrTransactionLimit
		}
		b.rows = append(b.rows, *msg.Insert)
		b.bytes += size
	case msg.Commit != nil && b.begin != nil && msg.Commit.CommitLSN == b.begin.FinalLSN:
		tx := Transaction{XID: b.begin.Xid, EndLSN: msg.Commit.TransactionEndLSN, CommitTime: msg.Commit.CommitTime, Rows: b.rows}
		b.resetBuffer()
		if len(tx.Rows) > 0 {
			return &tx, nil
		}
	default:
		b.resetBuffer()
		return nil, errors.New("postgres: inconsistent transaction sequence")
	}
	return nil, nil
}

func (b *transactionBuffer) resetBuffer() {
	// Detach the slice so subsequent inserts cannot overwrite a released batch.
	*b = transactionBuffer{limits: b.limits}
}

func (r *OutboxRow) countValueBytes() int64 {
	var total int64
	for i := range outboxFields {
		total += int64(len(*outboxFields[i].value(r)))
	}
	return total
}
