package postgres

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func createPaidRow() OutboxRow {
	return OutboxRow{
		ID: []byte("event-0001"), AggregateType: []byte("order"), AggregateID: []byte("001001"),
		EventType: []byte("OrderPaid"), EventVersion: []byte("1"),
		Timestamp: []byte("2026-12-22 23:26:00.123456+07"),
		Payload:   []byte("{\"id\":9007199254740993}"), Headers: []byte("{\"correlation_id\":\"checkout-42\"}"),
	}
}

func TestEventsPreserveApplicationData(t *testing.T) {
	row := createPaidRow()
	second := createPaidRow()
	second.ID = []byte("event-0002")
	second.Headers = nil
	tx := Transaction{XID: 44, EndLSN: 100, CommitTime: time.Unix(1, 0), Rows: []OutboxRow{row, second}}
	batch, err := tx.buildEvents(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if batch.XID != 44 || batch.EndLSN != 100 || len(batch.Events) != 2 || batch.Events[1].ID != "event-0002" || batch.Events[1].Headers != nil {
		t.Fatalf("unexpected batch: %+v", batch)
	}
	e := batch.Events[0]
	row.Payload[0] = '!'
	if e.ID != "event-0001" || e.AggregateID != "001001" || e.AggregateType != "order" || e.EventType != "OrderPaid" || e.EventVersion != 1 ||
		e.OccurredAt.Format(time.RFC3339Nano) != "2026-12-22T16:26:00.123456Z" || e.Headers["correlation_id"] != "checkout-42" || string(e.Payload) != "{\"id\":9007199254740993}" {
		t.Fatalf("unexpected event %+v", e)
	}
	data, err := json.Marshal(batch)
	if err != nil || strings.Contains(string(data), "LSN") || strings.Contains(string(data), "XID") || strings.Contains(string(data), "checkout-42") {
		t.Fatalf("unexpected metadata in value: %s, %v", data, err)
	}
}

func TestInvalidRowRejectsWholeBatch(t *testing.T) {
	for _, tc := range []struct {
		field  string
		change func(*OutboxRow)
	}{
		{"id", func(r *OutboxRow) { r.ID = nil }},
		{"aggregate_type", func(r *OutboxRow) { r.AggregateType = []byte(" ") }},
		{"aggregate_id", func(r *OutboxRow) { r.AggregateID = nil }},
		{"event_type", func(r *OutboxRow) { r.EventType = nil }},
		{"event_version", func(r *OutboxRow) { r.EventVersion = []byte("0") }},
		{"event_version", func(r *OutboxRow) { r.EventVersion = nil }},
		{"event_version", func(r *OutboxRow) { r.EventVersion = []byte("9223372036854775808") }},
		{"payload", func(r *OutboxRow) { r.Payload = nil }},
		{"payload", func(r *OutboxRow) { r.Payload = []byte(" null ") }},
		{"payload", func(r *OutboxRow) { r.Payload = []byte("{sensitive") }},
		{"headers", func(r *OutboxRow) { r.Headers = []byte("{\"sensitive\":false}") }},
		{"timestamp", func(r *OutboxRow) { r.Timestamp = nil }},
		{"timestamp", func(r *OutboxRow) { r.Timestamp = []byte("sensitive") }},
		{"timestamp", func(r *OutboxRow) { r.Timestamp = []byte("infinity") }},
	} {
		t.Run(tc.field, func(t *testing.T) {
			tx := Transaction{Rows: []OutboxRow{createPaidRow(), createPaidRow()}, EndLSN: 90}
			tc.change(&tx.Rows[1])
			got, err := tx.buildEvents(t.Context())
			if err == nil || !strings.Contains(err.Error(), "row 2: outbox."+tc.field) || strings.Contains(err.Error(), "sensitive") || got.Events != nil || got.EndLSN != 0 {
				t.Fatalf("batch %+v, error %v", got, err)
			}
		})
	}
}
