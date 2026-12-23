//go:build integration

package kafka

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/vietthanh1999/cdconnector/internal/outbox"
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
	create := kmsg.NewPtrCreateTopicsRequest()
	create.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: topic, NumPartitions: 3, ReplicationFactor: 1}}
	response, err := create.RequestWith(ctx, consumer)
	if err != nil {
		t.Fatal(err)
	}
	if err := kerr.ErrorForCode(response.Topics[0].ErrorCode); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		request := kmsg.NewPtrDeleteTopicsRequest()
		request.Topics = []kmsg.DeleteTopicsRequestTopic{{Topic: &topic}}
		response, err := request.RequestWith(cleanup, consumer)
		if err != nil {
			t.Error(err)
			return
		}
		if err := kerr.ErrorForCode(response.Topics[0].ErrorCode); err != nil {
			t.Error(err)
		}
	}()
	cfg := buildConfig(broker)
	cfg.TopicTemplate = domain + ".{{aggregate_type}}.events.v1"
	producer, err := OpenProducer(ctx, cfg, func(resolved string, event outbox.Event) ([]byte, error) {
		if resolved != topic {
			t.Fatalf("encoder received %q", resolved)
		}
		return event.Payload, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer producer.CloseSink(ctx)
	events := []outbox.Event{
		{ID: "event-1", AggregateType: "order", AggregateID: "1001", EventType: "OrderPaid", Payload: []byte(`{"status":"paid"}`)},
		{ID: "event-2", AggregateType: "order", AggregateID: "1001", EventType: "OrderShipped", Payload: []byte(`{"status":"shipped"}`)},
	}
	results := make(chan error, len(events))
	for _, event := range events {
		if err := producer.PublishEvent(ctx, event, func(err error) { results <- err }); err != nil {
			t.Fatal(err)
		}
	}
	if err := producer.CloseSink(ctx); err != nil {
		t.Fatal(err)
	}
	if len(results) != len(events) {
		t.Fatalf("got %d callbacks at close", len(results))
	}
	for range events {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	var records []*kgo.Record
	for len(records) < len(events) {
		fetches := consumer.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			t.Fatal(errs)
		}
		records = append(records, fetches.Records()...)
	}
	if len(records) != len(events) {
		t.Fatalf("received %d records", len(records))
	}
	for i, record := range records {
		if record.Topic != topic || record.Partition != records[0].Partition || string(record.Key) != "1001" || string(record.Value) != string(events[i].Payload) {
			t.Fatalf("record %d: topic=%s partition=%d key=%q value=%q", i, record.Topic, record.Partition, record.Key, record.Value)
		}
	}
}
