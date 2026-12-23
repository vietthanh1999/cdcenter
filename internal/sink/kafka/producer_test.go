package kafka

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/outbox"
)

func buildConfig(addr string) config.Sink {
	return config.Sink{PartitionKey: "aggregate_id", TopicTemplate: "test.{{aggregate_type}}.events.v1", Brokers: []string{addr}, Producer: config.Producer{
		BatchSize: 131072, Linger: 10 * time.Millisecond, Compression: "zstd", Acks: "all",
	}}
}

func encodeValue(_ context.Context, _ string, event outbox.Event) ([]byte, error) {
	return event.Payload, nil
}

func TestProducerFailure(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := buildConfig(listener.Addr().String())
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	startup, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	defer stop()
	if p, err := OpenProducer(startup, cfg, config.Serialization{}); err == nil || p != nil {
		t.Fatal("unreachable broker passed startup")
	}

	// Bypass the startup ping to exercise a failure after admission.
	client, err := createProducer(cfg, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	p := &Producer{client: client, encodeValue: encodeValue}
	defer p.CloseSink(ctx)
	results := make(chan error, 2)
	if err := p.PublishEvent(ctx, outbox.Event{AggregateType: "order", AggregateID: "1001"}, func(err error) { results <- err }); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-results:
		if !errors.Is(err, kgo.ErrRecordTimeout) {
			t.Fatalf("delivery error = %v", err)
		}
	case <-ctx.Done():
		t.Fatal("delivery did not time out")
	}
	for range 2 {
		if err := p.CloseSink(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if len(results) != 0 {
		t.Fatal("duplicate completion")
	}
	if err := p.PublishEvent(ctx, outbox.Event{AggregateType: "order", AggregateID: "1001"}, func(error) { t.Error("unexpected callback") }); !errors.Is(err, kgo.ErrClientClosed) {
		t.Fatal(err)
	}
}

func TestProducerRejections(t *testing.T) {
	cfg := buildConfig("127.0.0.1:1")
	client, err := createProducer(cfg, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	p := &Producer{client: client, encodeValue: encodeValue}
	defer p.CloseSink(ctx)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	completeEvent := func(error) { t.Error("rejected event completed") }
	if err := p.PublishEvent(cancelled, outbox.Event{AggregateType: "order", AggregateID: "1001"}, completeEvent); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := p.PublishEvent(ctx, outbox.Event{AggregateType: "order", AggregateID: "1001"}, nil); err == nil {
		t.Fatal("missing callback accepted")
	}
	p.encodeValue = func(context.Context, string, outbox.Event) ([]byte, error) {
		t.Fatal("encoded an invalid route")
		return nil, nil
	}
	if err := p.PublishEvent(ctx, outbox.Event{AggregateType: "bad/name", AggregateID: "1001"}, completeEvent); err == nil {
		t.Fatal("invalid topic accepted")
	}
	for _, id := range []string{"", "  ", "\xff"} {
		event := outbox.Event{ID: "never-use-as-key", AggregateType: "order", AggregateID: id}
		if err := p.PublishEvent(ctx, event, completeEvent); err == nil || !strings.Contains(err.Error(), "aggregate_id") {
			t.Errorf("aggregate ID %q: %v", id, err)
		}
	}
	failure := errors.New("encoding failed")
	p.encodeValue = func(context.Context, string, outbox.Event) ([]byte, error) { return nil, failure }
	if err := p.PublishEvent(ctx, outbox.Event{AggregateType: "order", AggregateID: "1001"}, completeEvent); !errors.Is(err, failure) {
		t.Fatal(err)
	}
}

func TestProducerCloseFailure(t *testing.T) {
	client, err := createProducer(buildConfig("127.0.0.1:1"), 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	p := &Producer{client: client, encodeValue: encodeValue}
	result := make(chan error, 1)
	if err := p.PublishEvent(t.Context(), outbox.Event{AggregateType: "order", AggregateID: "1001"}, func(err error) { result <- err }); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := p.CloseSink(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("close confirmed an undelivered record")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("missing completion after close")
	}
}

func TestProducerConfig(t *testing.T) {
	cfg := buildConfig("127.0.0.1:1")
	cfg.Producer.Linger = 13 * time.Millisecond
	client, err := createProducer(cfg, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	for option, want := range map[string]any{
		"RequiredAcks":           kgo.AllISRAcks(),
		"DisableIdempotentWrite": false,
		"ProducerBatchMaxBytes":  int32(cfg.Producer.BatchSize),
		"ProducerLinger":         cfg.Producer.Linger,
		"ProduceRequestTimeout":  10 * time.Second,
		"RecordDeliveryTimeout":  30 * time.Second,
	} {
		if got := client.OptValue(option); got != want {
			t.Errorf("%s = %v, want %v", option, got, want)
		}
	}
}

func TestProducerTopicTemplate(t *testing.T) {
	cfg := buildConfig("127.0.0.1:1")
	cfg.TopicTemplate = "{{schema}}.{{table}}"
	producer, err := OpenProducer(t.Context(), cfg, config.Serialization{})
	if producer != nil || err == nil || !strings.Contains(err.Error(), "sink.topic_template") {
		t.Fatalf("expected a template error before broker startup, got %v", err)
	}
}

func TestProducerPartitionKey(t *testing.T) {
	cfg := buildConfig("127.0.0.1:1")
	cfg.PartitionKey = "event_id"
	if _, err := OpenProducer(t.Context(), cfg, config.Serialization{}); err == nil || !strings.Contains(err.Error(), "sink.partition_key") {
		t.Fatalf("expected partition key error, got %v", err)
	}
}
