package config_test

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vietthanh1999/cdconnector/internal/config"
)

func writeConfig(t *testing.T, text string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "my config.yaml")
	if err := os.WriteFile(path, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadExample(t *testing.T) {
	const dsn = "host=localhost password='a: b # $c'\napplication_name=test"
	t.Setenv("POSTGRES_DSN", dsn)
	cfg, err := config.LoadConfig("../../configs/example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Connectors) != 1 || !cfg.Metrics.Enabled || cfg.Metrics.Port != 9090 {
		t.Fatal("unexpected connector count or metrics settings")
	}
	c := cfg.Connectors[0]
	if c.Name != "order-service" || c.Source.Type != "postgres" || c.Source.DSN != dsn ||
		c.Source.Slot != "order_outbox_slot" || c.Source.Publication != "order_outbox_pub" ||
		c.Source.Table != "public.outbox_events" {
		t.Fatal("unexpected source configuration")
	}
	mapping := config.Outbox{ID: "id", AggregateType: "aggregate_type", AggregateID: "aggregate_id", EventType: "event_type", EventVersion: "event_version", Payload: "payload", Headers: "headers", Timestamp: "created_at"}
	if c.Outbox != mapping {
		t.Fatal("unexpected outbox column mapping")
	}
	if c.Pipeline.Workers != 8 || c.Pipeline.BufferSize != 10000 || c.Delivery.Guarantee != "at_least_once" {
		t.Fatal("unexpected pipeline or delivery settings")
	}
	if c.Sink.Type != "kafka" || !slices.Equal(c.Sink.Brokers, []string{"kafka:9092"}) ||
		c.Sink.TopicTemplate != "commerce.{{aggregate_type}}.events.v1" || c.Sink.PartitionKey != "aggregate_id" {
		t.Fatal("unexpected sink configuration")
	}
	want := config.Producer{BatchSize: 131072, Linger: 10 * time.Millisecond, Compression: "zstd", Acks: "all"}
	if c.Sink.Producer != want {
		t.Fatal("unexpected producer settings")
	}
}

func TestExpandValues(t *testing.T) {
	t.Setenv("HOST", "localhost")
	t.Setenv("PORT", "9092")
	t.Setenv("ENABLED", "true")
	path := writeConfig(t, `# ${IGNORED_IN_COMMENT}
connectors:
  - sink:
      brokers: ["${HOST}:${PORT}", "other:9092"]
metrics:
  enabled: ${ENABLED}
  port: ${PORT}
`)
	cfg, err := config.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Metrics.Enabled || cfg.Metrics.Port != 9092 ||
		!slices.Equal(cfg.Connectors[0].Sink.Brokers, []string{"localhost:9092", "other:9092"}) {
		t.Fatal("environment references were not resolved")
	}
}

func TestLoadErrors(t *testing.T) {
	_, err := config.LoadConfig(filepath.Join(t.TempDir(), "missing.yaml"))
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected missing file error, got %v", err)
	}
	t.Setenv("TEST_SECRET", "private-value")
	for _, tc := range []struct{ name, text, want string }{
		{"empty", "", "empty configuration"},
		{"legacy tables", "connectors: [{source: {tables: [public.orders]}}]", "source.tables is unsupported"},
		{"mixed tables", "connectors: [{source: {table: public.outbox, tables: [public.orders]}}]", "source.tables is unsupported"},
		{"syntax", "connectors: [private-value", "malformed YAML"},
		{"wrong root", "- private-value", "mapping"},
		{"multiple documents", "{}\n---\n{}", "single YAML document"},
		{"missing variable", "connectors: \n  - name: ${CDCONNECTOR_UNSET_TEST_VAR_32DA}", "CDCONNECTOR_UNSET_TEST_VAR_32DA is not set"},
		{"invalid type", "metrics:\n  port: ${TEST_SECRET}", "field types"},
		{"duplicate key", "metrics: {}\nmetrics: {}", "duplicate keys"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := config.LoadConfig(writeConfig(t, tc.text))
			if cfg != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected error containing %q", tc.want)
			}
			if strings.Contains(err.Error(), "private-value") {
				t.Fatal("configuration error exposed a secret")
			}
		})
	}
}

func TestSerializationConfig(t *testing.T) {
	t.Setenv("POSTGRES_DSN", "postgres://localhost/commerce")
	example, err := os.ReadFile("../../configs/example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	const block = "    serialization:\n      format: json\n"
	if !strings.Contains(string(example), block) {
		t.Fatal("expected explicit JSON in example")
	}
	for _, setting := range []string{block, ""} {
		cfg, err := config.LoadConfig(writeConfig(t, strings.Replace(string(example), block, setting, 1)))
		if err != nil {
			t.Fatal(err)
		}
		if err := cfg.ValidateConfig(); err != nil {
			t.Fatal(err)
		}
		if cfg.Connectors[0].Serialization.Format != "json" {
			t.Fatal("expected JSON")
		}
	}
}

func TestRejectUnknownConfigFields(t *testing.T) {
	t.Setenv("TEST_SECRET", "private-value")
	for _, input := range []string{
		"connectros: []",
		"connectors: [{serialization: {formta: avro}}]",
		"connectors: [{source: {dnss: '${TEST_SECRET}'}}]",
		"connectors: [{serialization: {mappings: [{revison: 1}]}}]",
	} {
		cfg, err := config.LoadConfig(writeConfig(t, input))
		if cfg != nil || err == nil {
			t.Errorf("accepted unknown field in %s", input)
			continue
		}
		if strings.Contains(err.Error(), "private-value") {
			t.Fatal("leaked expanded value")
		}
	}
}

func TestRejectFractionalConfigValues(t *testing.T) {
	t.Setenv("REVISION", "2.9")
	for _, input := range []string{
		"connectors: [{serialization: {mappings: [{event_version: 1.8}]}}]",
		"connectors: [{serialization: {mappings: [{revision: 2.9}]}}]",
		"connectors:\n  - serialization:\n      mappings:\n        - revision: ${REVISION}",
		"connectors: [{pipeline: {workers: 2.5, buffer_size: 1}}]",
		"connectors: [{pipeline: {buffer_size: 2.3}}]",
		"connectors: [{sink: {producer: {batch_size: 512.1}}}]",
		"metrics: {port: 9090.2}",
		"metrics: {port: 9090.0}",
		"metrics: {port: !!float 9090.2}",
		"metrics: {port: 2e3}",
		"metrics: {port: .inf}",
		"connectors: [{serialization: {mappings: [{revision: &v 2.9, event_version: *v}]}}]",
		"metrics: {port: 9.0901e3}",
		"metrics: {port: 9000.0000000000001}",
	} {
		if _, err := config.LoadConfig(writeConfig(t, input)); err == nil {
			t.Errorf("accepted fractional setting: %s", input)
		}
	}
	cfg, err := config.LoadConfig(writeConfig(t, "connectors: [{name: 2.9, serialization: {mappings: [{event_version: 9007199254740993, revision: 2}]}}]"))
	if err != nil || cfg.Connectors[0].Name != "2.9" || cfg.Connectors[0].Serialization.Mappings[0].EventVersion != 9007199254740993 {
		t.Fatalf("expected exact text and integer values, got %v", err)
	}
}
