package postgres

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/vietthanh1999/cdconnector/internal/config"
)

func buildCustomFields() config.Outbox {
	return config.Outbox{ID: "event_key", AggregateType: "kind", AggregateID: "ref", EventType: "name", EventVersion: "revision", Payload: "body", Timestamp: "sent_at"}
}

func createMappingFixture() (*pglogrepl.RelationMessage, *pglogrepl.InsertMessage) {
	rel := &pglogrepl.RelationMessage{RelationID: 7, Namespace: "public", RelationName: "outbox"}
	tuple := &pglogrepl.TupleData{}
	for _, col := range []struct {
		name  string
		oid   uint32
		value string
	}{
		{"debug", pgtype.ByteaOID, "private"},
		{"body", pgtype.JSONOID, "{}"},
		{"sent_at", pgtype.TimestamptzOID, "2026-01-01 00:00:00+00"},
		{"event_key", pgtype.TextOID, "abc"},
		{"name", pgtype.VarcharOID, "Paid"},
		{"revision", pgtype.Int4OID, "2"},
		{"kind", pgtype.TextOID, "order"},
		{"ref", pgtype.Int8OID, "901"},
		{"meta", pgtype.JSONBOID, "{}"},
	} {
		rel.Columns = append(rel.Columns, &pglogrepl.RelationMessageColumn{Name: col.name, DataType: col.oid})
		tuple.Columns = append(tuple.Columns, &pglogrepl.TupleDataColumn{DataType: 't', Data: []byte(col.value)})
	}
	rel.ColumnNum = uint16(len(rel.Columns))
	tuple.ColumnNum = rel.ColumnNum
	return rel, &pglogrepl.InsertMessage{RelationID: 7, Tuple: tuple}
}

func TestRefreshReordersAndProjectsOnlyConfiguredFields(t *testing.T) {
	rel, insert := createMappingFixture()
	var mapping columnMapping
	fields := buildCustomFields()
	want := &OutboxRow{ID: []byte("abc"), AggregateType: []byte("order"), AggregateID: []byte("901"), EventType: []byte("Paid"), EventVersion: []byte("2"), Payload: []byte("{}"), Timestamp: []byte("2026-01-01 00:00:00+00")}
	for range 2 {
		if err := mapping.refreshMapping("public.outbox", fields, rel); err != nil {
			t.Fatal(err)
		}
		row, err := mapping.projectRow(insert)
		if err != nil || !reflect.DeepEqual(row, want) {
			t.Fatalf("row %v, err %v", row, err)
		}
		slices.Reverse(rel.Columns)
		slices.Reverse(insert.Tuple.Columns)
		fields.Headers = "meta"
		want.Headers = []byte("{}")
	}
}

func TestMappingFailure(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*pglogrepl.RelationMessage)
		want   string
	}{
		{"wrong schema", func(r *pglogrepl.RelationMessage) { r.Namespace = "other" }, "relation"},
		{"wrong table", func(r *pglogrepl.RelationMessage) { r.RelationName = "orders" }, "relation"},
		{"missing", func(r *pglogrepl.RelationMessage) { r.Columns[1].Name = "removed" }, "outbox.payload"},
		{"incompatible", func(r *pglogrepl.RelationMessage) { r.Columns[1].DataType = pgtype.TextOID }, "outbox.payload"},
		{"duplicate", func(r *pglogrepl.RelationMessage) { r.Columns[0].Name = "ref" }, "duplicate"},
		{"headers", func(r *pglogrepl.RelationMessage) { r.Columns[8].Name = "removed" }, "outbox.headers"},
		{"timezone", func(r *pglogrepl.RelationMessage) { r.Columns[2].DataType = pgtype.TimestampOID }, "outbox.timestamp"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rel, insert := createMappingFixture()
			var mapping columnMapping
			fields := buildCustomFields()
			fields.Headers = "meta"
			if err := mapping.refreshMapping("public.outbox", fields, rel); err != nil {
				t.Fatal(err)
			}
			tc.change(rel)
			if err := mapping.refreshMapping("public.outbox", fields, rel); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("unexpected error %v", err)
			}
			if _, err := mapping.projectRow(insert); err == nil {
				t.Fatal("reused stale mapping")
			}
		})
	}
}

func TestMappingIsolationAndNulls(t *testing.T) {
	rel, insert := createMappingFixture()
	var mapping, fresh columnMapping
	fields := buildCustomFields()
	fields.Headers = "meta"
	if err := mapping.refreshMapping("public.outbox", fields, rel); err != nil {
		t.Fatal(err)
	}
	if _, err := fresh.projectRow(insert); err == nil {
		t.Fatal("fresh stream reused metadata")
	}
	insert.Tuple.Columns[8].DataType = 'n'
	insert.Tuple.Columns[1].Data = []byte{}
	row, err := mapping.projectRow(insert)
	if err != nil || row.Headers != nil || row.Payload == nil {
		t.Fatalf("lost null or empty value: %v", err)
	}
	insert.RelationID++
	if _, err := mapping.projectRow(insert); err == nil {
		t.Fatal("accepted unknown relation")
	}
}

func TestMappedRowByteLimit(t *testing.T) {
	rel, insert := createMappingFixture()
	fields := buildCustomFields()
	for range 2 {
		var mapping columnMapping
		if err := mapping.refreshMapping("public.outbox", fields, rel); err != nil {
			t.Fatal(err)
		}
		row, err := mapping.projectRow(insert)
		if err != nil {
			t.Fatal(err)
		}
		var expected int64
		for i, col := range rel.Columns {
			if col.Name == "debug" || (col.Name == "meta" && fields.Headers == "") {
				continue
			}
			expected += int64(len(insert.Tuple.Columns[i].Data))
		}
		if got := row.countValueBytes(); got != expected {
			t.Fatalf("counted %d bytes, want %d", got, expected)
		}
		fields.Headers = "meta"
		slices.Reverse(rel.Columns)
		slices.Reverse(insert.Tuple.Columns)
	}
}
