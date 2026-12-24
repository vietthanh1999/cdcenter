package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
	"github.com/vietthanh1999/cdconnector/internal/config"
)

// OutboxRow holds only configured values in PostgreSQL text format.
// SQL NULL and omitted headers are nil. An empty string is a non-nil slice.
type OutboxRow struct {
	ID, AggregateType, AggregateID []byte
	EventType, EventVersion        []byte
	Payload, Timestamp, Headers    []byte
}

// MappedMessage carries exactly one transaction boundary or provisional row.
type MappedMessage struct {
	Begin  *pglogrepl.BeginMessage
	Insert *OutboxRow
	Commit *pglogrepl.CommitMessage
}

// ReadMappedOutbox resolves columns for one stream. Reconnecting always starts
// with an empty mapping, even if the database reuses the same relation ID.
func (c *Connections) ReadMappedOutbox(ctx context.Context, source config.Source, fields config.Outbox, progress *checkpoint.Manager, handle func(context.Context, MappedMessage) error) error {
	if handle == nil {
		return errors.New("postgres: missing mapped outbox handler")
	}
	if err := fields.ValidateMapping(); err != nil {
		return err
	}
	var mapping columnMapping
	return c.ReadOutbox(ctx, source.Slot, source.Publication, source.Table, progress, func(ctx context.Context, msg pglogrepl.Message) error {
		switch m := msg.(type) {
		case *pglogrepl.BeginMessage:
			return handle(ctx, MappedMessage{Begin: m})
		case *pglogrepl.RelationMessage:
			return mapping.refreshMapping(source.Table, fields, m)
		case *pglogrepl.InsertMessage:
			row, err := mapping.projectRow(m)
			if err != nil {
				return err
			}
			return handle(ctx, MappedMessage{Insert: row})
		case *pglogrepl.CommitMessage:
			return handle(ctx, MappedMessage{Commit: m})
		default:
			return errors.New("postgres: unexpected outbox message")
		}
	})
}

// Every field that can be projected also participates in the byte budget.
type outboxField struct {
	key    string
	types  []uint32
	column func(config.Outbox) string
	value  func(*OutboxRow) *[]byte
}

var (
	textTypes       = []uint32{pgtype.TextOID, pgtype.VarcharOID}
	integerTypes    = []uint32{pgtype.Int2OID, pgtype.Int4OID, pgtype.Int8OID}
	identifierTypes = []uint32{pgtype.UUIDOID, pgtype.TextOID, pgtype.VarcharOID, pgtype.Int2OID, pgtype.Int4OID, pgtype.Int8OID}
	jsonTypes       = []uint32{pgtype.JSONOID, pgtype.JSONBOID}
	outboxFields    = [...]outboxField{
		{"id", identifierTypes, func(c config.Outbox) string { return c.ID }, func(r *OutboxRow) *[]byte { return &r.ID }},
		{"aggregate_type", textTypes, func(c config.Outbox) string { return c.AggregateType }, func(r *OutboxRow) *[]byte { return &r.AggregateType }},
		{"aggregate_id", identifierTypes, func(c config.Outbox) string { return c.AggregateID }, func(r *OutboxRow) *[]byte { return &r.AggregateID }},
		{"event_type", textTypes, func(c config.Outbox) string { return c.EventType }, func(r *OutboxRow) *[]byte { return &r.EventType }},
		{"event_version", integerTypes, func(c config.Outbox) string { return c.EventVersion }, func(r *OutboxRow) *[]byte { return &r.EventVersion }},
		{"payload", jsonTypes, func(c config.Outbox) string { return c.Payload }, func(r *OutboxRow) *[]byte { return &r.Payload }},
		{"timestamp", []uint32{pgtype.TimestamptzOID}, func(c config.Outbox) string { return c.Timestamp }, func(r *OutboxRow) *[]byte { return &r.Timestamp }},
		{"headers", jsonTypes, func(c config.Outbox) string { return c.Headers }, func(r *OutboxRow) *[]byte { return &r.Headers }},
	}
)

type columnMapping struct {
	relationID uint32
	width      int
	positions  [len(outboxFields)]int
}

func (m *columnMapping) refreshMapping(table string, fields config.Outbox, rel *pglogrepl.RelationMessage) error {
	// Invalidate first so a failed refresh cannot leave a usable stale mapping.
	*m = columnMapping{}
	if rel.RelationID == 0 || rel.Namespace+"."+rel.RelationName != table || int(rel.ColumnNum) != len(rel.Columns) {
		return errors.New("postgres: unexpected outbox relation")
	}
	positions := make(map[string]int, len(rel.Columns))
	for i, col := range rel.Columns {
		if col == nil {
			return errors.New("postgres: invalid relation column")
		}
		if _, exists := positions[col.Name]; exists {
			return errors.New("postgres: duplicate relation column")
		}
		positions[col.Name] = i
	}

	next := columnMapping{relationID: rel.RelationID, width: len(rel.Columns)}
	for i, field := range outboxFields {
		name := field.column(fields)
		if field.key == "headers" && name == "" {
			next.positions[i] = -1
			continue
		}
		pos, ok := positions[name]
		if !ok {
			return fmt.Errorf("postgres: outbox.%s column missing from relation", field.key)
		}
		if !slices.Contains(field.types, rel.Columns[pos].DataType) {
			return fmt.Errorf("postgres: outbox.%s has incompatible type OID %d", field.key, rel.Columns[pos].DataType)
		}
		next.positions[i] = pos
	}
	*m = next
	return nil
}

func (m columnMapping) projectRow(insert *pglogrepl.InsertMessage) (*OutboxRow, error) {
	if m.relationID == 0 || insert.RelationID != m.relationID || insert.Tuple == nil || len(insert.Tuple.Columns) != m.width {
		return nil, errors.New("postgres: missing or inconsistent outbox mapping")
	}
	row := new(OutboxRow)
	for i, pos := range m.positions {
		if pos < 0 {
			continue
		}
		col := insert.Tuple.Columns[pos]
		if col == nil {
			return nil, errors.New("postgres: invalid mapped column")
		}
		switch col.DataType {
		case pglogrepl.TupleDataTypeNull:
			continue
		case pglogrepl.TupleDataTypeText:
			*outboxFields[i].value(row) = col.Data
		default:
			return nil, errors.New("postgres: expected text format for mapped column")
		}
	}
	return row, nil
}
