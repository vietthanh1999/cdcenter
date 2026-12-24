package postgres

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pglogrepl"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
)

// ReadOutbox delivers transaction boundaries, relation metadata and matching
// inserts in wire order. Inserts are provisional until the matching COMMIT.
func (c *Connections) ReadOutbox(ctx context.Context, slot, publication, table string, progress *checkpoint.Manager, handle func(context.Context, pglogrepl.Message) error) error {
	schema, name, ok := strings.Cut(table, ".")
	if !ok || strings.Contains(name, ".") || !isValidName(schema) || !isValidName(name) || handle == nil {
		return errors.New("postgres: expected a schema-qualified outbox table and a message handler")
	}
	d := decoder{schema: schema, table: name, relations: make(map[uint32]relationShape)}
	return c.ReadStream(ctx, slot, publication, progress, func(ctx context.Context, frame pglogrepl.XLogData) error {
		msg, err := d.decodeMessage(frame.WALData)
		if err != nil || msg == nil {
			return err
		}
		return handle(ctx, msg)
	})
}

type relationShape struct {
	columns uint16
	outbox  bool
}

// A decoder belongs to one protocol v1 stream. Relation IDs survive commits
// but PostgreSQL can refresh their metadata before the next insert.
type decoder struct {
	schema, table string
	relations     map[uint32]relationShape
	final         pglogrepl.LSN
}

var errInvalidMessage = errors.New("postgres: malformed pgoutput message")

func (d *decoder) decodeMessage(data []byte) (pglogrepl.Message, error) {
	if len(data) == 0 {
		return nil, errInvalidMessage
	}
	if (data[0] == 'B') != (d.final == 0) {
		return nil, errors.New("postgres: unexpected pgoutput transaction boundary")
	}
	if !isValidPayload(data) {
		return nil, errInvalidMessage
	}
	switch data[0] {
	case 'U', 'D', 'T', 'Y', 'O':
		// Non-insert changes, type declarations and origin metadata have no
		// outbox payload. Validate framing before ignoring them.
		return nil, nil
	}
	msg, err := pglogrepl.Parse(data)
	if err != nil {
		return nil, errInvalidMessage
	}
	switch m := msg.(type) {
	case *pglogrepl.BeginMessage:
		if m.Xid == 0 || m.FinalLSN == 0 {
			return nil, errInvalidMessage
		}
		d.final = m.FinalLSN
	case *pglogrepl.RelationMessage:
		match := m.Namespace == d.schema && m.RelationName == d.table
		d.relations[m.RelationID] = relationShape{columns: m.ColumnNum, outbox: match}
		if !match {
			return nil, nil
		}
	case *pglogrepl.InsertMessage:
		rel, ok := d.relations[m.RelationID]
		if !ok || rel.columns != m.Tuple.ColumnNum {
			return nil, errors.New("postgres: missing or inconsistent pgoutput relation metadata")
		}
		if !rel.outbox {
			return nil, nil
		}
	case *pglogrepl.CommitMessage:
		if m.Flags != 0 || m.CommitLSN != d.final || m.TransactionEndLSN <= m.CommitLSN {
			return nil, errors.New("postgres: inconsistent pgoutput commit positions")
		}
		d.final = 0
	}
	return msg, nil
}
