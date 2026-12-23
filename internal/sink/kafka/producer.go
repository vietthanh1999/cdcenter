// Package kafka delivers prepared records through a franz-go producer.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/outbox"
	"github.com/vietthanh1999/cdconnector/internal/relay"
	"github.com/vietthanh1999/cdconnector/internal/routing"
)

// Record contains the key and value supplied by the caller.
type Record struct {
	Key, Value []byte
}

// RecordBuilder prepares the key and value for a resolved topic. Keep the bytes immutable until completion.
type RecordBuilder func(topic string, event outbox.Event) (Record, error)

// Producer implements relay.Sink. The caller serializes operations.
type Producer struct {
	client      *kgo.Client
	topics      routing.TopicTemplate
	buildRecord RecordBuilder
	closeErr    error
}

var _ relay.Sink = (*Producer)(nil)

// OpenProducer verifies broker connectivity before accepting events.
func OpenProducer(ctx context.Context, cfg config.Sink, buildRecord RecordBuilder) (*Producer, error) {
	if buildRecord == nil {
		return nil, errors.New("kafka: record builder is required")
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
	return &Producer{client: client, topics: topics, buildRecord: buildRecord}, nil
}

func createProducer(cfg config.Sink, timeout time.Duration) (*kgo.Client, error) {
	if err := cfg.ValidateProducer(); err != nil {
		return nil, err
	}
	p := cfg.Producer
	codec := kgo.NoCompression()
	switch p.Compression {
	case "gzip":
		codec = kgo.GzipCompression()
	case "snappy":
		codec = kgo.SnappyCompression()
	case "lz4":
		codec = kgo.Lz4Compression()
	case "zstd":
		codec = kgo.ZstdCompression()
	}
	// Keep franz-go's default idempotent writes and require all in-sync replicas.
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchMaxBytes(int32(p.BatchSize)),
		kgo.ProducerLinger(p.Linger),
		kgo.ProducerBatchCompression(codec),
		kgo.ProduceRequestTimeout(10*time.Second),
		kgo.RecordDeliveryTimeout(timeout),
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
	record, err := p.buildRecord(topic, event)
	if err != nil {
		return fmt.Errorf("kafka: build record: %w", err)
	}
	// TryProduce reports even queue saturation through the promise.
	msg := &kgo.Record{Topic: topic, Key: record.Key, Value: record.Value}
	p.client.TryProduce(ctx, msg, func(_ *kgo.Record, err error) {
		complete(err)
	})
	return nil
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
