package kafka

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/encoding"
	"github.com/vietthanh1999/cdconnector/internal/outbox"
	"github.com/vietthanh1999/cdconnector/internal/relay"
	"github.com/vietthanh1999/cdconnector/internal/routing"
)

func buildConfig(addr string) config.Sink {
	return config.Sink{PartitionKey: "aggregate_id", TopicTemplate: "test.{{aggregate_type}}.events.v1", Brokers: []string{addr}, Producer: config.Producer{
		BatchSize: 131072, Linger: 10 * time.Millisecond, Compression: "zstd", Acks: "all",
	}}
}

func encodeValue(_ context.Context, _ string, event outbox.Event) ([]byte, error) {
	return event.Payload, nil
}

func TestUnavailableBrokerFailsStartupAndDelivery(t *testing.T) {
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
	source := relay.TransactionRef{Connector: "orders", XID: 42, EndLSN: 120}
	event := outbox.Event{ID: "paid", AggregateType: "order", AggregateID: "1001"}
	attempt, err := relay.SubmitTransaction(ctx, p, source, []outbox.Event{event})
	if err != nil {
		t.Fatal(err)
	}
	results, err := attempt.WaitForDelivery(ctx)
	if !errors.Is(err, kgo.ErrRecordTimeout) || len(results) != 1 {
		t.Fatalf("expected one timed-out delivery, got %v, error %v", results, err)
	}
	result := results[0]
	if !errors.Is(result.Err, kgo.ErrRecordTimeout) || !errors.Is(result.Err, relay.ErrTransient) || result.Transaction != source || result.EventID != event.ID {
		t.Fatalf("delivery results %v, error %v", results, err)
	}
	for range 2 {
		if err := p.CloseSink(ctx); err != nil {
			t.Fatal(err)
		}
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
	cfg.Producer.Linger = time.Minute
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
		"RecordDeliveryTimeout":  90 * time.Second,
	} {
		if got := client.OptValue(option); got != want {
			t.Errorf("%s = %v, want %v", option, got, want)
		}
	}
}

func TestProducerLimits(t *testing.T) {
	for _, size := range []int{512, 100 << 20} {
		for _, linger := range []time.Duration{0, time.Minute} {
			cfg := buildConfig("127.0.0.1:1")
			cfg.Producer.BatchSize, cfg.Producer.Linger = size, linger
			client, err := createProducer(cfg, time.Second)
			if err != nil {
				t.Errorf("batch size %d, linger %s: %v", size, linger, err)
				continue
			}
			client.Close()
		}
	}
	for field, change := range map[string]func(*config.Producer){
		"batch_size":  func(p *config.Producer) { p.BatchSize = 0 },
		"linger":      func(p *config.Producer) { p.Linger = -time.Millisecond },
		"compression": func(p *config.Producer) { p.Compression = "brotli" },
	} {
		cfg := buildConfig("127.0.0.1:1")
		change(&cfg.Producer)
		if _, err := OpenProducer(t.Context(), cfg, config.Serialization{}); err == nil || !strings.Contains(err.Error(), "sink.producer."+field) {
			t.Errorf("%s: expected a field error before broker startup, got %v", field, err)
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

func TestSchemaLookupFailureStopsSubmissionBeforeEnqueue(t *testing.T) {
	cfg := buildConfig("127.0.0.1:1")
	client, err := createProducer(cfg, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	topics, err := routing.ParseTopicTemplate(cfg.TopicTemplate)
	if err != nil {
		t.Fatal(err)
	}
	lookupErr := errors.New("schema unavailable")
	calls := 0
	resolveSchema := func(_ context.Context, topic string, event outbox.Event) ([]byte, error) {
		calls++
		if topic != "test.order.events.v1" || event.ID != "paid" {
			t.Fatalf("unexpected lookup for %s on %s", event.ID, topic)
		}
		return nil, lookupErr
	}
	producer := &Producer{client: client, topics: topics, encodeValue: resolveSchema}
	events := []outbox.Event{
		{ID: "paid", AggregateType: "order", AggregateID: "1001"},
		{ID: "skipped", AggregateType: "order", AggregateID: "1001"},
	}
	attempt, err := relay.SubmitTransaction(t.Context(), producer, relay.TransactionRef{}, events)
	if !errors.Is(err, lookupErr) || calls != 1 || client.BufferedProduceRecords() != 0 {
		t.Fatalf("lookup calls %d, buffered %d, error %v", calls, client.BufferedProduceRecords(), err)
	}
	results, err := attempt.WaitForDelivery(t.Context())
	if !errors.Is(err, lookupErr) || len(results) != 0 {
		t.Fatalf("results %v, error %v", results, err)
	}
}

func TestProducerCompressionModes(t *testing.T) {
	modes := config.ListCompressionModes()
	if len(modes) != len(compressionCodecs) {
		t.Fatal("keep the adapter codecs in sync with offline validation")
	}
	for _, mode := range modes {
		codec, ok := compressionCodecs[mode]
		if !ok || (codec == kgo.NoCompression()) != (mode == "" || mode == "none") {
			t.Errorf("unexpected Kafka codec for %q", mode)
		}
	}
}

func TestDeliveryErrorClassification(t *testing.T) {
	for _, tc := range []struct {
		err       error
		transient bool
	}{
		{kgo.ErrRecordTimeout, true},
		{kgo.ErrRecordRetries, true},
		{kgo.ErrMaxBuffered, true},
		{kerr.NotEnoughReplicas, true},
		{kerr.UnknownTopicOrPartition, true},
		{kerr.MessageTooLarge, false},
		{kerr.TopicAuthorizationFailed, false},
		{kgo.ErrClientClosed, false},
		{context.Canceled, false},
		{errors.New("unrecognized"), false},
	} {
		got := mapDeliveryError(tc.err)
		if !errors.Is(got, tc.err) || errors.Is(got, relay.ErrTransient) != tc.transient {
			t.Errorf("%v: got %v, want transient %t", tc.err, got, tc.transient)
		}
	}
	if mapDeliveryError(nil) != nil {
		t.Error("success became an error")
	}
}

func TestRegistryErrorClassification(t *testing.T) {
	status := http.StatusServiceUnavailable
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }))
	defer server.Close()
	cfg := buildConfig("127.0.0.1:1")
	client, err := createProducer(cfg, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	topics, err := routing.ParseTopicTemplate(cfg.TopicTemplate)
	if err != nil {
		t.Fatal(err)
	}
	encoder, err := encoding.ResolveEncoder(config.Serialization{
		Format: "avro", SchemaRegistry: config.SchemaRegistry{URL: server.URL},
		Mappings: []config.SchemaMapping{{Topic: "test.order.events.v1", EventType: "OrderPaid", EventVersion: 1, Subject: "paid", Revision: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	p := &Producer{client: client, topics: topics, encodeValue: encoder}
	event := outbox.Event{ID: "paid", AggregateType: "order", AggregateID: "1001", EventType: "OrderPaid", EventVersion: 1, OccurredAt: time.Now(), Payload: []byte("{}")}
	for code, transient := range map[int]bool{503: true, 429: true, 401: false, 404: false, 400: false} {
		status = code
		err := p.PublishEvent(t.Context(), event, func(error) { t.Error("unencoded event reached Kafka") })
		if err == nil || errors.Is(err, relay.ErrTransient) != transient {
			t.Errorf("status %d: got %v, want transient %t", code, err, transient)
		}
	}
	if client.BufferedProduceRecords() != 0 {
		t.Error("registry failure enqueued a record")
	}
}
