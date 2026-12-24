// Package kafka delivers prepared records through a franz-go producer.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/encoding"
	"github.com/vietthanh1999/cdconnector/internal/outbox"
	"github.com/vietthanh1999/cdconnector/internal/relay"
	"github.com/vietthanh1999/cdconnector/internal/routing"
	"github.com/vietthanh1999/cdconnector/internal/schemaregistry"
)

// Producer implements relay.Sink. The caller serializes operations.
type Producer struct {
	client      *kgo.Client
	topics      routing.TopicTemplate
	encodeValue encoding.Encoder
	closeErr    error
}

var _ relay.Sink = (*Producer)(nil)

// OpenProducer verifies broker connectivity before accepting events.
func OpenProducer(ctx context.Context, cfg config.Sink, serialization config.Serialization) (*Producer, error) {
	encodeValue, err := encoding.ResolveEncoder(serialization)
	if err != nil {
		return nil, err
	}
	topics, err := routing.ParseTopicTemplate(cfg.TopicTemplate)
	if err != nil {
		return nil, err
	}
	client, err := createProducer(cfg, 30*time.Second)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx); err != nil {
		client.Close()
		return nil, fmt.Errorf("kafka: ping brokers: %w", err)
	}
	return &Producer{client: client, topics: topics, encodeValue: encodeValue}, nil
}

var compressionCodecs = map[string]kgo.CompressionCodec{
	"": kgo.NoCompression(), "none": kgo.NoCompression(),
	"gzip": kgo.GzipCompression(), "snappy": kgo.SnappyCompression(),
	"lz4": kgo.Lz4Compression(), "zstd": kgo.ZstdCompression(),
}

func createProducer(cfg config.Sink, deliveryBudget time.Duration) (*kgo.Client, error) {
	if err := cfg.ValidateProducer(); err != nil {
		return nil, err
	}
	p := cfg.Producer
	codec, ok := compressionCodecs[p.Compression]
	if !ok {
		return nil, errors.New("kafka: unsupported producer compression")
	}
	// Keep franz-go's default idempotent writes and require all in-sync replicas.
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchMaxBytes(int32(p.BatchSize)),
		kgo.ProducerLinger(p.Linger),
		kgo.ProducerBatchCompression(codec),
		kgo.ProduceRequestTimeout(10*time.Second),
		// franz-go starts the timeout when a record enters the batch.
		kgo.RecordDeliveryTimeout(p.Linger+deliveryBudget),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka: create producer: %w", err)
	}
	return client, nil
}

func (p *Producer) PublishEvent(ctx context.Context, event outbox.Event, complete func(error)) error {
	if p.client == nil {
		return kgo.ErrClientClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if complete == nil {
		return errors.New("kafka: completion callback is required")
	}
	topic, err := p.topics.ResolveTopic(event.AggregateType)
	if err != nil {
		return err
	}
	key, err := routing.ResolveKey(event.AggregateID)
	if err != nil {
		return err
	}
	headers := event.Headers
	event.Headers = nil
	value, err := p.encodeValue(ctx, topic, event)
	if err != nil {
		return fmt.Errorf("kafka: encode value: %w", mapDeliveryError(err))
	}
	// TryProduce reports even queue saturation through the promise.
	msg := &kgo.Record{Topic: topic, Key: key, Value: value, Headers: mapHeaders(headers)}
	p.client.TryProduce(ctx, msg, func(_ *kgo.Record, err error) {
		complete(mapDeliveryError(err))
	})
	return nil
}

// mapDeliveryError classifies final outcomes for the relay. franz-go has already
// used its own retries by this point. Unrecognized errors stay permanent.
func mapDeliveryError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, schemaregistry.ErrTransient),
		errors.Is(err, kgo.ErrRecordTimeout), errors.Is(err, kgo.ErrRecordRetries), errors.Is(err, kgo.ErrMaxBuffered),
		kerr.IsRetriable(err), kgo.IsRetryableBrokerErr(err):
		return fmt.Errorf("%w: %w", relay.ErrTransient, err)
	}
	return err
}

func (p *Producer) FlushEvents(ctx context.Context) error {
	if p.client == nil {
		return kgo.ErrClientClosed
	}
	if err := p.client.Flush(ctx); err != nil {
		return fmt.Errorf("kafka: flush records: %w", err)
	}
	return nil
}

func (p *Producer) CloseSink(ctx context.Context) error {
	if p.client != nil {
		p.closeErr = p.FlushEvents(ctx)
		p.client.Close()
		p.client = nil
	}
	return p.closeErr
}

// mapHeaders emits one Kafka header per application entry in stable key order.
func mapHeaders(headers map[string]string) []kgo.RecordHeader {
	if len(headers) == 0 {
		return nil
	}
	result := make([]kgo.RecordHeader, 0, len(headers))
	for _, name := range slices.Sorted(maps.Keys(headers)) {
		result = append(result, kgo.RecordHeader{Key: name, Value: []byte(headers[name])})
	}
	return result
}
