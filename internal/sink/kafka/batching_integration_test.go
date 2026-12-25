//go:build integration

package kafka

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/outbox"
	"github.com/vietthanh1999/cdconnector/internal/relay"
)

// readBatches fetches the stored batches of partition 0 without decoding them.
func readBatches(ctx context.Context, t *testing.T, client *kgo.Client, topic string) []kmsg.RecordBatch {
	t.Helper()
	metadata := kmsg.NewPtrMetadataRequest()
	metadata.Topics = []kmsg.MetadataRequestTopic{{Topic: &topic}}
	found, err := metadata.RequestWith(ctx, client)
	if err != nil {
		t.Fatal(err)
	}
	partition := kmsg.NewFetchRequestTopicPartition()
	partition.PartitionMaxBytes = 10 << 20
	target := kmsg.NewFetchRequestTopic()
	target.Topic, target.TopicID = topic, found.Topics[0].TopicID
	target.Partitions = []kmsg.FetchRequestTopicPartition{partition}
	request := kmsg.NewPtrFetchRequest()
	request.MaxBytes, request.MaxWaitMillis = 10<<20, 1000
	request.Topics = []kmsg.FetchRequestTopic{target}
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		t.Fatal(err)
	}
	if err := kerr.ErrorForCode(response.ErrorCode); err != nil {
		t.Fatal(err)
	}
	stored := response.Topics[0].Partitions[0]
	if err := kerr.ErrorForCode(stored.ErrorCode); err != nil {
		t.Fatal(err)
	}
	var batches []kmsg.RecordBatch
	for raw := stored.RecordBatches; len(raw) > 0; {
		var batch kmsg.RecordBatch
		// The length field excludes the 8-byte offset and its own 4 bytes.
		size := 12
		if len(raw) >= size {
			size += int(binary.BigEndian.Uint32(raw[8:12]))
		}
		if size > len(raw) {
			t.Fatal("truncated batch")
		}
		if err := batch.ReadFrom(raw[:size]); err != nil {
			t.Fatal(err)
		}
		batches = append(batches, batch)
		raw = raw[size:]
	}
	return batches
}

func TestCompressedBatches(t *testing.T) {
	broker := os.Getenv("CDC_TEST_KAFKA_BROKER")
	if broker == "" {
		t.Fatal("set CDC_TEST_KAFKA_BROKER or run make kafka-check")
	}
	// Codec IDs come from the Kafka record batch format.
	codecs := map[string]kgo.CompressionCodecType{"": 0, "none": 0, "gzip": 1, "snappy": 2, "lz4": 3, "zstd": 4}
	for _, mode := range config.ListCompressionModes() {
		t.Run("mode="+mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			domain := fmt.Sprintf("cdconnector%d", time.Now().UnixNano())
			topic := domain + ".order.events.v1"
			consumer, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumeTopics(topic),
				kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
			if err != nil {
				t.Fatal(err)
			}
			defer consumer.Close()
			defer createTopic(ctx, t, consumer, topic, 1)()

			cfg := buildConfig(broker)
			cfg.TopicTemplate = domain + ".{{aggregate_type}}.events.v1"
			cfg.Producer.Compression = mode
			producer, err := OpenProducer(ctx, cfg, config.Serialization{})
			if err != nil {
				t.Fatal(err)
			}
			defer producer.CloseSink(ctx)

			// Together the events exceed one batch, so the size limit must split them.
			payload := []byte(`{"note":"` + strings.Repeat("paid ", 200) + `"}`)
			events := make([]outbox.Event, 300)
			for i := range events {
				events[i] = outbox.Event{
					ID: fmt.Sprintf("event-%d", i), AggregateType: "order", AggregateID: "1001",
					EventType: "OrderPaid", EventVersion: 1, OccurredAt: time.Now().UTC(), Payload: payload,
				}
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

			var records []*kgo.Record
			for len(records) < len(events) {
				fetches := consumer.PollFetches(ctx)
				if errs := fetches.Errors(); len(errs) > 0 {
					t.Fatal(errs)
				}
				records = append(records, fetches.Records()...)
			}
			if len(records) != len(events) {
				t.Fatalf("received %d records, want %d", len(records), len(events))
			}
			for i, record := range records {
				var got outbox.Event
				if err := json.Unmarshal(record.Value, &got); err != nil {
					t.Fatal(err)
				}
				if got.ID != events[i].ID || string(got.Payload) != string(payload) {
					t.Fatalf("record %d: unexpected event %s", i, got.ID)
				}
			}

			batches := readBatches(ctx, t, consumer, topic)
			if count := len(batches); count < 2 || count >= len(events) {
				t.Fatalf("%d events arrived in %d batches", len(events), count)
			}
			total := 0
			for _, batch := range batches {
				total += int(batch.NumRecords)
				// The low three attribute bits hold the codec.
				codec := kgo.CompressionCodecType(batch.Attributes & 7)
				if codec != codecs[mode] {
					t.Errorf("codec %d, want %d", codec, codecs[mode])
				}
				content, err := kgo.DefaultDecompressor().Decompress(batch.Records, codec)
				if err != nil {
					t.Fatal(err)
				}
				if len(content) > cfg.Producer.BatchSize {
					t.Errorf("batch holds %d bytes, limit %d", len(content), cfg.Producer.BatchSize)
				}
				if codec != 0 && len(batch.Records) >= len(content) {
					t.Errorf("batch did not shrink: %d of %d bytes", len(batch.Records), len(content))
				}
			}
			if total != len(events) {
				t.Errorf("batches hold %d records, want %d", total, len(events))
			}
		})
	}
}
