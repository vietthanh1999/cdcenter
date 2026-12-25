//go:build integration

package kafka

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/outbox"
	"github.com/vietthanh1999/cdconnector/internal/relay"
)

func TestProducerDelivery(t *testing.T) {
	broker := os.Getenv("CDC_TEST_KAFKA_BROKER")
	if broker == "" {
		t.Fatal("set CDC_TEST_KAFKA_BROKER or run make kafka-check")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	domain := fmt.Sprintf("cdconnector%d", time.Now().UnixNano())
	topic := domain + ".order.events.v1"
	consumer, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	defer createTopic(ctx, t, consumer, topic, 3)()
	cfg := buildConfig(broker)
	cfg.TopicTemplate = domain + ".{{aggregate_type}}.events.v1"
	producer, err := OpenProducer(ctx, cfg, config.Serialization{})
	if err != nil {
		t.Fatal(err)
	}
	defer producer.CloseSink(ctx)
	when := time.Date(2026, 12, 22, 16, 26, 0, 0, time.UTC)
	events := []outbox.Event{
		{
			ID: "event-1", AggregateType: "order", AggregateID: "1001",
			EventType: "OrderPaid", EventVersion: 2, OccurredAt: when,
			Headers: map[string]string{"trace": "đơn", "correlation_id": "checkout-42"},
			Payload: []byte(`{"status":"paid"}`),
		},
		{
			ID: "event-2", AggregateType: "order", AggregateID: "1001",
			EventType: "OrderShipped", EventVersion: 1, OccurredAt: when,
			Payload: []byte(`{"status":"shipped"}`),
		},
	}
	source := relay.TransactionRef{Connector: "orders", XID: 42, EndLSN: 120}
	attempt, err := relay.SubmitTransaction(ctx, producer, source, events)
	if err != nil {
		t.Fatal(err)
	}
	results, err := attempt.WaitForDelivery(ctx)
	if err != nil {
		t.Fatal(err)
	}
	checkDeliveredRows(t, source, events, results)

	// A valid prefix can reach Kafka even when JSON encoding rejects the next row.
	partial := relay.TransactionRef{Connector: "orders", XID: 43, EndLSN: 140}
	invalid := events[1]
	invalid.Payload = []byte("{")
	partialDelivery, submitErr := relay.SubmitTransaction(ctx, producer, partial, []outbox.Event{events[0], invalid, events[1]})
	if submitErr == nil {
		t.Fatal("invalid JSON accepted")
	}
	prefix, err := partialDelivery.WaitForDelivery(ctx)
	if !errors.Is(err, submitErr) {
		t.Fatalf("lost submission error: %v", err)
	}
	checkDeliveredRows(t, partial, events[:1], prefix)

	expectedRecords := append(events, events[0])
	if err := producer.CloseSink(ctx); err != nil {
		t.Fatal(err)
	}
	var records []*kgo.Record
	for len(records) < len(expectedRecords) {
		fetches := consumer.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			t.Fatal(errs)
		}
		records = append(records, fetches.Records()...)
	}
	if len(records) != len(expectedRecords) {
		t.Fatalf("received %d records", len(records))
	}
	for i, record := range records {
		var got outbox.Event
		decoder := json.NewDecoder(bytes.NewReader(record.Value))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&got); err != nil {
			t.Fatal(err)
		}
		want := expectedRecords[i]
		want.Headers = nil
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("record %d: unexpected envelope %s", i, record.Value)
		}
		var headers []kgo.RecordHeader
		if len(expectedRecords[i].Headers) > 0 {
			headers = []kgo.RecordHeader{{Key: "correlation_id", Value: []byte("checkout-42")}, {Key: "trace", Value: []byte("đơn")}}
		}
		if len(record.Headers) != len(headers) || len(headers) > 0 && !reflect.DeepEqual(record.Headers, headers) {
			t.Fatalf("record %d: unexpected headers %v", i, record.Headers)
		}
		if record.Topic != topic || record.Partition != records[0].Partition || string(record.Key) != "1001" {
			t.Fatalf("record %d: topic=%s partition=%d key=%q value=%q", i, record.Topic, record.Partition, record.Key, record.Value)
		}
	}
}

func checkDeliveredRows(t *testing.T, source relay.TransactionRef, events []outbox.Event, results []relay.DeliveryResult) {
	t.Helper()
	if len(results) != len(events) {
		t.Fatalf("got %d reports for %d accepted events", len(results), len(events))
	}
	for i, result := range results {
		want := relay.DeliveryResult{Transaction: source, Index: i, EventID: events[i].ID}
		if result != want {
			t.Fatalf("row %d: got %+v, want %+v", i, result, want)
		}
	}
}

// createTopic returns a cleanup that the caller must run before closing client.
func createTopic(ctx context.Context, t *testing.T, client *kgo.Client, topic string, partitions int32) func() {
	t.Helper()
	create := kmsg.NewPtrCreateTopicsRequest()
	create.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: topic, NumPartitions: partitions, ReplicationFactor: 1}}
	response, err := create.RequestWith(ctx, client)
	if err != nil {
		t.Fatal(err)
	}
	if err := kerr.ErrorForCode(response.Topics[0].ErrorCode); err != nil {
		t.Fatal(err)
	}
	return func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		request := kmsg.NewPtrDeleteTopicsRequest()
		request.Topics = []kmsg.DeleteTopicsRequestTopic{{Topic: &topic}}
		response, err := request.RequestWith(cleanup, client)
		if err != nil {
			t.Error(err)
			return
		}
		if err := kerr.ErrorForCode(response.Topics[0].ErrorCode); err != nil {
			t.Error(err)
		}
	}
}
