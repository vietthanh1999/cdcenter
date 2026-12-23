package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"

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
func (c *Connections) ReadMappedOutbox(ctx context.Context, source config.Source, fields config.Outbox, handle func(context.Context, MappedMessage) error) error {
	if handle == nil {
		return errors.New("postgres: missing mapped outbox handler")
	}
	if err := fields.ValidateMapping(); err != nil {
		return err
	}
	var mapping columnMapping
	return c.ReadOutbox(ctx, source.Slot, source.Publication, source.Table, func(ctx context.Context, msg pglogrepl.Message) error {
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

// Only one table is eligible for projection per connector.
type columnMapping struct {
	relationID                     uint32
	width                          int
	id, aggregateType, aggregateID int
	eventType, eventVersion        int
	payload, timestamp, headers    int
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

	next := columnMapping{relationID: rel.RelationID, width: len(rel.Columns), headers: -1}
	text := []uint32{pgtype.TextOID, pgtype.VarcharOID}
	integer := []uint32{pgtype.Int2OID, pgtype.Int4OID, pgtype.Int8OID}
	identifier := []uint32{pgtype.UUIDOID, pgtype.TextOID, pgtype.VarcharOID, pgtype.Int2OID, pgtype.Int4OID, pgtype.Int8OID}
	json := []uint32{pgtype.JSONOID, pgtype.JSONBOID}
	for _, field := range []struct {
		key, name string
		types     []uint32
		index     *int
	}{
		{"id", fields.ID, identifier, &next.id},
		{"aggregate_type", fields.AggregateType, text, &next.aggregateType},
		{"aggregate_id", fields.AggregateID, identifier, &next.aggregateID},
		{"event_type", fields.EventType, text, &next.eventType},
		{"event_version", fields.EventVersion, integer, &next.eventVersion},
		{"payload", fields.Payload, json, &next.payload},
		{"timestamp", fields.Timestamp, []uint32{pgtype.TimestamptzOID}, &next.timestamp},
		{"headers", fields.Headers, json, &next.headers},
	} {
		if field.key == "headers" && field.name == "" {
			continue
		}
		pos, ok := positions[field.name]
		if !ok {
			return fmt.Errorf("postgres: outbox.%s column missing from relation", field.key)
		}
		if !slices.Contains(field.types, rel.Columns[pos].DataType) {
			return fmt.Errorf("postgres: outbox.%s has incompatible type OID %d", field.key, rel.Columns[pos].DataType)
		}
		*field.index = pos
	}
	*m = next
	return nil
}

func (m columnMapping) projectRow(insert *pglogrepl.InsertMessage) (*OutboxRow, error) {
	if m.relationID == 0 || insert.RelationID != m.relationID || insert.Tuple == nil || len(insert.Tuple.Columns) != m.width {
		return nil, errors.New("postgres: missing or inconsistent outbox mapping")
	}
	row := new(OutboxRow)
	for _, field := range []struct {
		index int
		value *[]byte
	}{
		{m.id, &row.ID}, {m.aggregateType, &row.AggregateType}, {m.aggregateID, &row.AggregateID},
		{m.eventType, &row.EventType}, {m.eventVersion, &row.EventVersion}, {m.payload, &row.Payload},
		{m.timestamp, &row.Timestamp}, {m.headers, &row.Headers},
	} {
		if field.index < 0 {
			continue
		}
		col := insert.Tuple.Columns[field.index]
		if col == nil {
			return nil, errors.New("postgres: invalid mapped column")
		}
		switch col.DataType {
		case pglogrepl.TupleDataTypeNull:
			continue
		case pglogrepl.TupleDataTypeText:
			*field.value = col.Data
		default:
			return nil, errors.New("postgres: expected text format for mapped column")
		}
	}
	return row, nil
}
