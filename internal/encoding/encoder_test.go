package encoding_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/encoding"
	"github.com/vietthanh1999/cdconnector/internal/outbox"
)

func TestJSONValue(t *testing.T) {
	want, err := os.ReadFile("testdata/order-paid.json")
	if err != nil {
		t.Fatal(err)
	}
	event := outbox.Event{
		ID: "evt-01", AggregateType: "order", AggregateID: "001001", EventType: "OrderPaid", EventVersion: 7,
		OccurredAt: time.Date(2026, 12, 22, 23, 26, 0, 123456000, time.FixedZone("UTC+7", 7*60*60)),
		Payload:    []byte(`{"items": [{"id":9007199254740993,"count":2}], "paid":true, "note":null}`),
		Headers:    map[string]string{"correlation_id": "checkout-42"},
	}
	for _, format := range []string{"", "json"} {
		encodeValue, err := encoding.ResolveEncoder(config.Serialization{Format: format})
		if err != nil {
			t.Fatal(err)
		}
		got, err := encodeValue(t.Context(), "commerce.order.events.v1", event)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, bytes.TrimSpace(want)) {
			t.Errorf("format %q: got %s, want %s", format, got, want)
		}
	}
}

func TestInvalidEvent(t *testing.T) {
	encodeValue, err := encoding.ResolveEncoder(config.Serialization{Format: "json"})
	if err != nil {
		t.Fatal(err)
	}
	event := outbox.Event{ID: "a", AggregateID: "1", AggregateType: "order", EventType: "OrderPaid", EventVersion: 1, OccurredAt: time.Now(), Payload: []byte("{")}
	if value, err := encodeValue(t.Context(), "orders", event); err == nil || value != nil {
		t.Fatal("accepted invalid JSON payload")
	}
}

func TestEncoderPreflight(t *testing.T) {
	event := outbox.Event{ID: "1", AggregateType: "order", AggregateID: "1", EventType: "Paid", EventVersion: 1, OccurredAt: time.Now()}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, settings := range []config.Serialization{{}, {Format: "avro", SchemaRegistry: config.SchemaRegistry{URL: "http://localhost"}, Mappings: []config.SchemaMapping{{Topic: "orders", EventType: "Paid", EventVersion: 1, Subject: "paid", Revision: 1}}}} {
		encodeValue, err := encoding.ResolveEncoder(settings)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := encodeValue(ctx, "unknown", outbox.Event{}); !errors.Is(err, context.Canceled) {
			t.Errorf("%q did not honor cancellation first: %v", settings.Format, err)
		}
		for _, raw := range []string{`{"text":"\uD800"}`, `[{"\udc00":1}]`} {
			event.Payload = []byte(raw)
			if _, err := encodeValue(t.Context(), "unknown", event); err == nil || !strings.Contains(err.Error(), "outbox.payload") {
				t.Errorf("%q expected invalid payload, got %v", settings.Format, err)
			}
		}
	}
}
