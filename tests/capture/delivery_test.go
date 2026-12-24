//go:build integration && e2e

package capture_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/linkedin/goavro/v2"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/outbox"
	"github.com/vietthanh1999/cdconnector/internal/relay"
	"github.com/vietthanh1999/cdconnector/internal/sink/kafka"
	"github.com/vietthanh1999/cdconnector/internal/source/postgres"
)

// Use the same committed WAL history for both encoders. Never start a registry
// until the independent JSON consumer has verified the final marker.
func TestOutboxDelivery(t *testing.T) {
	broker := os.Getenv("CDC_TEST_KAFKA_BROKER")
	if broker == "" {
		t.Fatal("run make e2e-check")
	}
	connector, batches := captureHistory(t, false)
	connector.Sink.Brokers = []string{broker}
	jsonConnector := connector
	jsonEvents := checkTopicDelivery(t, connector, batches, "commerce.order.events.v1")

	endpoint := startRegistry(t)
	const topic = "commerce.order.events.v2"
	connector.Sink.TopicTemplate = "commerce.{{aggregate_type}}.events.v2"
	connector.Serialization = config.Serialization{Format: "avro", SchemaRegistry: config.SchemaRegistry{URL: endpoint}}
	for _, kind := range []string{"OrderPaid", "CaptureMarker"} {
		subject := topic + "-" + kind
		registerSchema(t, endpoint, subject, kind)
		connector.Serialization.Mappings = append(connector.Serialization.Mappings, config.SchemaMapping{
			Topic: topic, EventType: kind, EventVersion: 1, Subject: subject, Revision: 1,
		})
	}
	connector.Serialization.SchemaRegistry.URL = startFlakyRegistry(t, endpoint)
	avroEvents := checkTopicDelivery(t, connector, batches, topic)
	if !reflect.DeepEqual(jsonEvents, avroEvents) {
		t.Fatalf("wire contracts differ: JSON %+v Avro %+v", jsonEvents, avroEvents)
	}
	// Capture never acknowledged the slot, so the same history streams again.
	checkSlotFeedback(t, jsonConnector, batches[len(batches)-1].EndLSN)
}

// checkSlotFeedback runs the live path from PostgreSQL through Kafka and back.
func checkSlotFeedback(t *testing.T, connector config.Connector, want pglogrepl.LSN) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	producer, err := kafka.OpenProducer(ctx, connector.Sink, connector.Serialization)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.CloseSink(ctx)
	reader, err := postgres.OpenSessions(ctx, connector.Source.DSN)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.CloseSessions(context.Background())
	observer, err := pgx.Connect(ctx, connector.Source.DSN)
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Close(context.Background())
	start, err := reader.ReadSlotPosition(ctx, connector.Source.Slot)
	if err != nil || start >= want {
		t.Fatalf("slot starts at %s before %s, error %v", start, want, err)
	}
	progress := checkpoint.StartSession(uint64(start))
	coordinator := relay.StartCoordinator(connector.Name, progress)
	streamCtx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() {
		done <- reader.ReadEvents(streamCtx, connector.Source, connector.Outbox, postgres.TransactionLimits{MaxRows: 10, MaxBytes: 65536}, progress,
			func(ctx context.Context, batch postgres.EventBatch) error {
				ref := relay.TransactionRef{Connector: connector.Name, XID: batch.XID, EndLSN: uint64(batch.EndLSN)}
				if err := coordinator.RegisterTransaction(ref, len(batch.Events)); err != nil {
					return err
				}
				results, err := relay.DeliverTransaction(ctx, producer, ref, batch.Events, relay.BuildRetryPolicy())
				if err != nil {
					return err
				}
				for _, result := range results {
					if err := coordinator.ApplyDeliveryResult(result); err != nil {
						return err
					}
				}
				return nil
			})
	}()
	for confirmed := start; confirmed != want; {
		select {
		case err := <-done:
			t.Fatalf("stream stopped at %s: %v", confirmed, err)
		case <-time.After(50 * time.Millisecond):
		}
		var text string
		if err := observer.QueryRow(ctx, "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=$1", connector.Source.Slot).Scan(&text); err != nil {
			t.Fatal(err)
		}
		if confirmed, err = pglogrepl.ParseLSN(text); err != nil || confirmed > want {
			t.Fatalf("slot confirmed %s beyond %s, error %v", text, want, err)
		}
	}
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("stream ended with %v", err)
	}
}

// This consumer owns its wire model and has no dependency on the producer codec.
type consumedEvent struct {
	ID          string `json:"event_id"`
	Type        string `json:"event_type"`
	Version     int64  `json:"event_version"`
	Aggregate   string `json:"aggregate_type"`
	AggregateID string `json:"aggregate_id"`
	OccurredAt  string `json:"occurred_at"`
	Payload     struct {
		OrderID int64 `json:"order_id"`
	} `json:"payload"`
}

func checkTopicDelivery(t *testing.T, connector config.Connector, batches []postgres.EventBatch, topic string) []consumedEvent {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	cfg := config.Config{Connectors: []config.Connector{connector}}
	if err := cfg.ValidateConfig(); err != nil {
		t.Fatal(err)
	}
	consumer, err := kgo.NewClient(kgo.SeedBrokers(connector.Sink.Brokers...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	request := kmsg.NewPtrCreateTopicsRequest()
	request.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}}
	created, err := request.RequestWith(ctx, consumer)
	if err != nil {
		t.Fatal(err)
	}
	if err := kerr.ErrorForCode(created.Topics[0].ErrorCode); err != nil {
		t.Fatal(err)
	}
	publishCapturedEvents(t, ctx, connector, batches)
	return consumeTopicEvents(t, ctx, consumer, topic, connector.Serialization, batches)
}

func publishCapturedEvents(t *testing.T, ctx context.Context, connector config.Connector, batches []postgres.EventBatch) {
	t.Helper()
	producer, err := kafka.OpenProducer(ctx, connector.Sink, connector.Serialization)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.CloseSink(ctx)
	progress := checkpoint.StartSession(0)
	coordinator := relay.StartCoordinator(connector.Name, progress)
	retries := 0
	policy := relay.RetryPolicy{InitialDelay: 5 * time.Millisecond, MaxDelay: 20 * time.Millisecond, OnRetry: func(cause error, _ time.Duration) {
		retries++
		if !errors.Is(cause, relay.ErrTransient) {
			t.Errorf("retried a permanent failure: %v", cause)
		}
	}}
	for i, batch := range batches {
		ref := relay.TransactionRef{Connector: connector.Name, XID: batch.XID, EndLSN: uint64(batch.EndLSN)}
		if err := progress.UpdateReadLSN(ref.EndLSN); err != nil {
			t.Fatal(err)
		}
		if err := coordinator.RegisterTransaction(ref, len(batch.Events)); err != nil {
			t.Fatal(err)
		}
		before := progress.ReadProgress().CandidateLSN
		if i == 0 && connector.Serialization.Format == "avro" {
			invalid := batch.Events[0]
			invalid.Payload = []byte(`{"order_id":"wrong-type"}`)
			// The registry recovers during this call, then the payload fails for good.
			if results, err := relay.DeliverTransaction(ctx, producer, ref, []outbox.Event{invalid}, policy); err == nil || errors.Is(err, relay.ErrTransient) || results != nil {
				t.Fatalf("invalid Avro: %v, %v", results, err)
			}
		}
		results, err := relay.DeliverTransaction(ctx, producer, ref, batch.Events, policy)
		if err != nil || len(results) != 1 || results[0].Transaction != ref || results[0].EventID != batch.Events[0].ID {
			t.Fatalf("delivery: %v, %v", results, err)
		}
		if got := progress.ReadProgress().CandidateLSN; got != before || got >= ref.EndLSN {
			t.Fatalf("candidate LSN %d advanced before results were collected", got)
		}
		for _, result := range results {
			if err := coordinator.ApplyDeliveryResult(result); err != nil {
				t.Fatal(err)
			}
		}
		if got := progress.ReadProgress().CandidateLSN; got != ref.EndLSN {
			t.Fatalf("candidate LSN = %d, want %d", got, ref.EndLSN)
		}
	}
	want := 0
	if connector.Serialization.Format == "avro" {
		want = registryOutage * len(batches) // Each batch resolves a different writer.
	}
	if retries != want {
		t.Fatalf("retried %d times, want %d", retries, want)
	}
	if err := producer.CloseSink(ctx); err != nil {
		t.Fatal(err)
	}
}

func consumeTopicEvents(t *testing.T, ctx context.Context, consumer *kgo.Client, topic string, settings config.Serialization, batches []postgres.EventBatch) []consumedEvent {
	t.Helper()
	var decoded []consumedEvent
	for len(decoded) < len(batches) {
		fetches := consumer.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			t.Fatal(errs)
		}
		for _, record := range fetches.Records() {
			i := len(decoded)
			if i >= len(batches) || record.Topic != topic || string(record.Key) != "1001" || record.Offset != int64(i) {
				t.Fatalf("unexpected record %s at %d", record.Topic, record.Offset)
			}
			want := batches[i].Events[0]
			if len(record.Headers) != len(want.Headers) {
				t.Fatalf("unexpected headers: %v", record.Headers)
			}
			for _, header := range record.Headers {
				if value, ok := want.Headers[header.Key]; !ok || value != string(header.Value) {
					t.Fatalf("wrong header %q", header.Key)
				}
			}
			value := record.Value
			if settings.Format == "avro" {
				value = decodeAvroValue(t, ctx, settings.SchemaRegistry.URL, value)
			}
			var got consumedEvent
			decoder := json.NewDecoder(bytes.NewReader(value))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&got); err != nil {
				t.Fatal(err)
			}
			if got.ID != want.ID || got.Type != want.EventType || got.Version != want.EventVersion ||
				got.Aggregate != "order" || got.AggregateID != "1001" ||
				got.OccurredAt != want.OccurredAt.UTC().Format(time.RFC3339Nano) || got.Payload.OrderID != 1001 {
				t.Fatalf("unexpected decoded event: %+v", got)
			}
			decoded = append(decoded, got)
		}
	}
	return decoded
}

// registryOutage counts the failed lookups before each writer becomes available.
const registryOutage = 2

func startFlakyRegistry(t *testing.T, endpoint string) string {
	t.Helper()
	target, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(&url.URL{Scheme: target.Scheme, Host: target.Host})
	var mu sync.Mutex
	failures := make(map[string]int)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		unavailable := strings.Contains(r.URL.Path, "/versions/") && failures[r.URL.Path] < registryOutage
		if unavailable {
			failures[r.URL.Path]++
		}
		mu.Unlock()
		if unavailable {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	return server.URL + target.Path
}

const registryPath = "/apis/ccompat/v7"

func startRegistry(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	container, err := testcontainers.Run(ctx, "apicurio/apicurio-registry:3.1.2",
		testcontainers.WithExposedPorts("8080/tcp"),
		testcontainers.WithWaitStrategy(wait.ForHTTP(registryPath+"/subjects").WithPort("8080/tcp").WithStartupTimeout(90*time.Second)))
	testcontainers.CleanupContainer(t, container)
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := container.PortEndpoint(ctx, "8080/tcp", "http")
	if err != nil {
		t.Fatal(err)
	}
	return endpoint + registryPath
}

func registerSchema(t *testing.T, endpoint, subject, kind string) {
	t.Helper()
	schema, err := os.ReadFile("../../examples/avro/order-paid.avsc")
	if err != nil {
		t.Fatal(err)
	}
	schema = bytes.Replace(schema, []byte(`"OrderPaid"`), []byte(fmt.Sprintf("%q", kind)), 1)
	data, err := json.Marshal(map[string]string{"schema": string(schema), "schemaType": "AVRO"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/subjects/"+subject+"/versions", bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		t.Fatalf("register %s: %s", subject, resp.Status)
	}
}

func decodeAvroValue(t *testing.T, ctx context.Context, endpoint string, frame []byte) []byte {
	t.Helper()
	if len(frame) < 6 || frame[0] != 0 {
		t.Fatal("expected Confluent frame")
	}
	id := binary.BigEndian.Uint32(frame[1:5])
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/schemas/ids/%d", endpoint, id), nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var writer struct{ Schema string }
	if err := json.NewDecoder(resp.Body).Decode(&writer); err != nil {
		t.Fatal(err)
	}
	codec, err := goavro.NewCodec(writer.Schema)
	if err != nil {
		t.Fatal(err)
	}
	datum, rest, err := codec.NativeFromBinary(frame[5:])
	if err != nil || len(rest) != 0 {
		t.Fatalf("decode writer %d: %v", id, err)
	}
	data, err := json.Marshal(datum)
	if err != nil {
		t.Fatal(err)
	}
	return data
}
