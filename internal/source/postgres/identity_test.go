package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/linkedin/goavro/v2"

	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/encoding"
	"github.com/vietthanh1999/cdconnector/internal/outbox"
	"github.com/vietthanh1999/cdconnector/internal/relay"
)

const identityTopic = "orders"

// encodedSink keeps every encoded copy and fails the first delivery of each event.
type encodedSink struct {
	encode encoding.Encoder
	failed map[string]bool
	values [][]byte
}

func (s *encodedSink) PublishEvent(ctx context.Context, event outbox.Event, complete func(error)) error {
	value, err := s.encode(ctx, identityTopic, event)
	if err != nil {
		return err
	}
	s.values = append(s.values, value)
	if !s.failed[event.ID] {
		s.failed[event.ID] = true
		complete(relay.ErrTransient)
		return nil
	}
	complete(nil)
	return nil
}

func (*encodedSink) FlushEvents(context.Context) error { return nil }
func (*encodedSink) CloseSink(context.Context) error   { return nil }

type identityFormat struct {
	name   string
	encode encoding.Encoder
	decode func([]byte) (map[string]any, error)
}

func buildEventEncoders(t *testing.T) []identityFormat {
	t.Helper()
	schema, err := os.ReadFile("../../../examples/avro/order-paid.avsc")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"subject": "order", "version": 1, "id": 7, "schema": string(schema)})
	}))
	t.Cleanup(server.Close)
	codec, err := goavro.NewCodec(string(schema))
	if err != nil {
		t.Fatal(err)
	}
	settings := config.Serialization{Format: "avro", SchemaRegistry: config.SchemaRegistry{URL: server.URL}}
	for version, kind := range []string{"OrderPaid", "OrderShipped"} {
		settings.Mappings = append(settings.Mappings, config.SchemaMapping{
			Topic: identityTopic, EventType: kind, EventVersion: int64(version + 1), Subject: "order", Revision: 1,
		})
	}
	formats := []identityFormat{
		{name: "json", decode: func(value []byte) (fields map[string]any, err error) {
			err = json.Unmarshal(value, &fields)
			return fields, err
		}},
		{name: "avro", decode: func(value []byte) (map[string]any, error) {
			native, rest, err := codec.NativeFromBinary(value[5:])
			if err != nil || len(rest) > 0 {
				return nil, fmt.Errorf("decode with %d trailing bytes: %w", len(rest), err)
			}
			return native.(map[string]any), nil
		}},
	}
	for i, serialization := range []config.Serialization{{Format: "json"}, settings} {
		if formats[i].encode, err = encoding.ResolveEncoder(serialization); err != nil {
			t.Fatal(err)
		}
	}
	return formats
}

func TestRepeatedDeliveryPreservesIdentity(t *testing.T) {
	paid, shipped := createPaidRow(), createPaidRow()
	paid.Payload = []byte(`{"order_id":1001}`)
	shipped.Payload = paid.Payload
	shipped.ID, shipped.EventType, shipped.EventVersion = []byte("event-0002"), []byte("OrderShipped"), []byte("2")
	// The second transaction repeats one row at another LSN and row index.
	history := []Transaction{
		{XID: 44, EndLSN: 100, Rows: []OutboxRow{paid, shipped}},
		{XID: 91, EndLSN: 5000, Rows: []OutboxRow{shipped}},
	}
	want := []string{
		"event-0001 OrderPaid 1", "event-0002 OrderShipped 2", // Failed attempt.
		"event-0001 OrderPaid 1", "event-0002 OrderShipped 2", // Retry.
		"event-0002 OrderShipped 2", // Redelivery at another LSN.
	}
	policy := relay.RetryPolicy{InitialDelay: time.Millisecond, MaxDelay: time.Millisecond}
	for _, format := range buildEventEncoders(t) {
		t.Run(format.name, func(t *testing.T) {
			sink := &encodedSink{encode: format.encode, failed: make(map[string]bool)}
			for _, tx := range history {
				batch, err := tx.buildEvents(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				ref := relay.TransactionRef{Connector: "orders", XID: batch.XID, EndLSN: uint64(batch.EndLSN)}
				results, err := relay.DeliverTransaction(t.Context(), sink, ref, batch.Events, policy)
				if err != nil || len(results) != len(tx.Rows) {
					t.Fatalf("results %v, error %v", results, err)
				}
				for i, result := range results {
					if result.EventID != string(tx.Rows[i].ID) || result.Transaction != ref {
						t.Fatalf("row %d reported as %+v", i, result)
					}
				}
			}
			if len(sink.values) != len(want) {
				t.Fatalf("got %d encoded copies, want %d", len(sink.values), len(want))
			}
			for i, value := range sink.values {
				fields, err := format.decode(value)
				if err != nil {
					t.Fatal(err)
				}
				got := fmt.Sprint(fields["event_id"], " ", fields["event_type"], " ", fields["event_version"])
				if got != want[i] || fields["aggregate_id"] != "001001" {
					t.Errorf("copy %d decoded as %q for aggregate %v, want %q", i, got, fields["aggregate_id"], want[i])
				}
			}
		})
	}
}

func TestBlankEventIsRejected(t *testing.T) {
	event, err := createPaidRow().buildEvent()
	if err != nil {
		t.Fatal(err)
	}
	event.Payload = []byte(`{"order_id":1001}`)
	formats := buildEventEncoders(t)
	for _, format := range formats {
		if _, err := format.encode(t.Context(), identityTopic, event); err != nil {
			t.Fatalf("%s rejected a valid event: %v", format.name, err)
		}
	}
	for _, id := range []string{"", " \t\n"} {
		row := createPaidRow()
		row.ID = []byte(id)
		if batch, err := (Transaction{EndLSN: 100, Rows: []OutboxRow{row}}).buildEvents(t.Context()); err == nil || batch.Events != nil {
			t.Errorf("mapped blank ID %q", id)
		}
		event.ID = id
		for _, format := range formats {
			if value, err := format.encode(t.Context(), identityTopic, event); err == nil || value != nil {
				t.Errorf("%s encoded blank ID %q", format.name, id)
			}
		}
	}
}
