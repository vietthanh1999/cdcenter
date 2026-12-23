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
	create.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}}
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
	producer, err := OpenProducer(ctx, cfg, func(resolved string, event outbox.Event) (Record, error) {
		if resolved != topic {
			t.Fatalf("builder received %q", resolved)
		}
		return Record{Key: []byte("supplied-key"), Value: event.Payload}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer producer.CloseSink(ctx)
	results := make(chan error, 2)
	const value = `{"status":"paid"}`
	if err := producer.PublishEvent(ctx, outbox.Event{AggregateType: "order", Payload: []byte(value)}, func(err error) { results <- err }); err != nil {
		t.Fatal(err)
	}
	if err := producer.CloseSink(ctx); err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 {
		t.Fatalf("got %d callbacks at close", len(results))
	}
	if err := <-results; err != nil {
		t.Fatal(err)
	}
	fetches := consumer.PollFetches(ctx)
	if errs := fetches.Errors(); len(errs) > 0 {
		t.Fatal(errs)
	}
	records := fetches.Records()
	if len(records) != 1 || records[0].Topic != topic || string(records[0].Key) != "supplied-key" || string(records[0].Value) != value {
		t.Fatalf("unexpected Kafka records: %v", records)
	}
}
