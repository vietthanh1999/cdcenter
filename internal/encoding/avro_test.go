package encoding_test

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/linkedin/goavro/v2"

	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/encoding"
	"github.com/vietthanh1999/cdconnector/internal/outbox"
	"github.com/vietthanh1999/cdconnector/internal/schemaregistry"
)

func TestAvroEvent(t *testing.T) {
	schema, err := os.ReadFile("../../examples/avro/order-paid.avsc")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/subjects/paid/versions/2" {
			http.NotFound(w, r)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"subject": "paid", "version": 2, "id": 321, "schema": string(schema)})
	}))
	defer server.Close()
	settings := config.Serialization{Format: "avro", SchemaRegistry: config.SchemaRegistry{URL: server.URL}, Mappings: []config.SchemaMapping{
		{Topic: "orders", EventType: "OrderPaid", EventVersion: 3, Subject: "paid", Revision: 2},
		{Topic: "orders", EventType: "Missing", EventVersion: 3, Subject: "missing", Revision: 1},
	}}
	encodeValue, err := encoding.ResolveEncoder(settings)
	if err != nil {
		t.Fatal(err)
	}
	event := outbox.Event{ID: "original", AggregateID: "0001", AggregateType: "order", EventType: "OrderPaid", EventVersion: 3, OccurredAt: time.Date(2026, 12, 22, 23, 26, 0, 123456000, time.FixedZone("UTC+7", 7*3600)), Payload: []byte(`{"order_id":9007199254740993}`)}
	value, err := encodeValue(t.Context(), "orders", event)
	if err != nil {
		t.Fatal(err)
	}
	if len(value) < 6 || value[0] != 0 || binary.BigEndian.Uint32(value[1:5]) != 321 {
		t.Fatal("invalid framing")
	}
	codec, err := goavro.NewCodec(string(schema))
	if err != nil {
		t.Fatal(err)
	}
	decoded, rest, err := codec.NativeFromBinary(value[5:])
	if err != nil || len(rest) > 0 {
		t.Fatal("decode", err)
	}
	fields := decoded.(map[string]any)
	if fields["payload"].(map[string]any)["order_id"] != int64(9007199254740993) || fields["event_version"] != int64(3) || fields["occurred_at"] != "2026-12-22T16:26:00.123456Z" {
		t.Fatal(fields)
	}
	for _, payload := range []string{`{"order_id":1,"order_id":2}`, `{"order_id":1,"order_\u0069d":2}`, `{"order_id":1.5}`, `{"order_id":"1"}`, `{"order_id":9223372036854775808}`, `{"order_id":1,"extra":2}`, `{}`} {
		event.Payload = []byte(payload)
		if value, err := encodeValue(t.Context(), "orders", event); err == nil || value != nil {
			t.Fatalf("accepted %s", payload)
		}
	}
	event.EventType = "Missing"
	if v, err := encodeValue(t.Context(), "orders", event); v != nil || !errors.Is(err, schemaregistry.ErrMissing) {
		t.Fatal(err)
	}
	event.EventType = "Unmapped"
	if v, err := encodeValue(context.Background(), "orders", event); v != nil || !errors.Is(err, schemaregistry.ErrInvalid) {
		t.Fatal(err)
	}
}
