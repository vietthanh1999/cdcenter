package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pglogrepl"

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
// the reader without sending delivery feedback.
func (c *Connections) ReadTransactions(ctx context.Context, source config.Source, fields config.Outbox, limits TransactionLimits, handle func(context.Context, Transaction) error) error {
	if limits.MaxRows <= 0 || limits.MaxBytes <= 0 {
		return errors.New("postgres: transaction row and byte limits must be positive")
	}
	if handle == nil {
		return errors.New("postgres: missing transaction handler")
	}

	// The buffer belongs to this stream only. Any exit discards the pending
	// transaction and a reconnect starts from the slot's confirmed position.
	buffer := transactionBuffer{limits: limits}
	return c.ReadMappedOutbox(ctx, source, fields, func(ctx context.Context, msg MappedMessage) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		tx, err := buffer.consumeMessage(msg)
		if err != nil || tx == nil {
			return err
		}
		return handle(ctx, *tx)
	})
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
	for _, value := range [][]byte{r.ID, r.AggregateType, r.AggregateID, r.EventType, r.EventVersion, r.Payload, r.Timestamp, r.Headers} {
		total += int64(len(value))
	}
	return total
}
