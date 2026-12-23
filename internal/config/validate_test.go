package config_test

import (
	"strings"
	"testing"
	"time"

	"github.com/vietthanh1999/cdconnector/internal/config"
)

func loadExampleConfig(t *testing.T) *config.Config {
	t.Helper()
	t.Setenv("POSTGRES_DSN", "postgres://user:private-value@localhost/commerce")
	cfg, err := config.LoadConfig("../../configs/example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestValidateExample(t *testing.T) {
	cfg := loadExampleConfig(t)
	if err := cfg.ValidateConfig(); err != nil {
		t.Fatal(err)
	}
	second := cfg.Connectors[0]
	second.Name = "second"
	second.Source.Table = "billing.events"
	second.Outbox.ID = "uuid"
	second.Outbox.Headers = ""
	second.Sink.TopicTemplate = "billing.{{aggregate_type}}"
	second.Source.Slot = "second_slot"
	second.Pipeline = config.Pipeline{Workers: 1, BufferSize: 1}
	second.Sink.Producer.BatchSize = 512
	second.Sink.Producer.Linger = 0
	cfg.Connectors = append(cfg.Connectors, second)
	for _, metrics := range []config.Metrics{{}, {Enabled: true, Port: 1}, {Enabled: true, Port: 65535}} {
		cfg.Metrics = metrics
		if err := cfg.ValidateConfig(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestValidateConnector(t *testing.T) {
	for _, tc := range []struct {
		field  string
		change func(*config.Connector)
	}{
		{"name", func(c *config.Connector) { c.Name = " " }},
		{"source.type", func(c *config.Connector) { c.Source.Type = "mysql" }},
		{"source.dsn", func(c *config.Connector) { c.Source.DSN = "" }},
		{"source.slot", func(c *config.Connector) { c.Source.Slot = " " }},
		{"source.publication", func(c *config.Connector) { c.Source.Publication = "" }},
		{"source.table", func(c *config.Connector) { c.Source.Table = "" }},
		{"source.table", func(c *config.Connector) { c.Source.Table = "outbox" }},
		{"source.table", func(c *config.Connector) { c.Source.Table = "public.a,public.b" }},
		{"outbox.id", func(c *config.Connector) { c.Outbox.ID = "" }},
		{"outbox.aggregate_id", func(c *config.Connector) { c.Outbox.AggregateID = c.Outbox.ID }},
		{"outbox.payload", func(c *config.Connector) { c.Outbox.Payload = " " }},
		{"outbox.headers", func(c *config.Connector) { c.Outbox.Headers = "a.b" }},
		{"outbox.event_version", func(c *config.Connector) { c.Outbox.EventVersion = "" }},
		{"outbox.timestamp", func(c *config.Connector) { c.Outbox.Timestamp = "" }},
		{"outbox.event_type", func(c *config.Connector) { c.Outbox.EventType = "" }},
		{"outbox.aggregate_type", func(c *config.Connector) { c.Outbox.AggregateType = "" }},
		{"sink.topic_template", func(c *config.Connector) { c.Sink.TopicTemplate = "cdc.{{schema}}.{{table}}" }},
		{"sink.partition_key", func(c *config.Connector) { c.Sink.PartitionKey = "primary_key" }},
		{"pipeline.workers", func(c *config.Connector) { c.Pipeline.Workers = 0 }},
		{"pipeline.buffer_size", func(c *config.Connector) { c.Pipeline.BufferSize = -1 }},
		{"sink.type", func(c *config.Connector) { c.Sink.Type = "" }},
		{"sink.brokers", func(c *config.Connector) { c.Sink.Brokers = nil }},
		{"sink.brokers[0]", func(c *config.Connector) { c.Sink.Brokers[0] = " " }},
		{"sink.topic_template", func(c *config.Connector) { c.Sink.TopicTemplate = "" }},
		{"sink.partition_key", func(c *config.Connector) { c.Sink.PartitionKey = " " }},
		{"sink.producer.batch_size", func(c *config.Connector) { c.Sink.Producer.BatchSize = 511 }},
		{"sink.producer.batch_size", func(c *config.Connector) { c.Sink.Producer.BatchSize = (100 << 20) + 1 }},
		{"sink.producer.compression", func(c *config.Connector) { c.Sink.Producer.Compression = "unknown" }},
		{"sink.producer.linger", func(c *config.Connector) { c.Sink.Producer.Linger = time.Minute + 1 }},
		{"sink.producer.linger", func(c *config.Connector) { c.Sink.Producer.Linger = -time.Millisecond }},
		{"sink.producer.acks", func(c *config.Connector) { c.Sink.Producer.Acks = "" }},
		{"delivery.guarantee", func(c *config.Connector) { c.Delivery.Guarantee = "exactly_once" }},
	} {
		t.Run(tc.field, func(t *testing.T) {
			cfg := loadExampleConfig(t)
			tc.change(&cfg.Connectors[0])
			checkInvalidConfig(t, cfg, "connectors[0]."+tc.field)
		})
	}
}

func TestValidateConfig(t *testing.T) {
	for _, tc := range []struct {
		name, field string
		change      func(*config.Config)
	}{
		{"empty", "connectors", func(cfg *config.Config) { cfg.Connectors = nil }},
		{"duplicate", "connectors[1].name", func(cfg *config.Config) {
			second := cfg.Connectors[0]
			second.Name += " "
			cfg.Connectors = append(cfg.Connectors, second)
		}},
		{"second connector", "connectors[1].source.slot", func(cfg *config.Config) {
			second := cfg.Connectors[0]
			second.Name = "second"
			second.Source.Slot = ""
			cfg.Connectors = append(cfg.Connectors, second)
		}},
		{"zero port", "metrics.port", func(cfg *config.Config) { cfg.Metrics.Port = 0 }},
		{"large port", "metrics.port", func(cfg *config.Config) { cfg.Metrics.Port = 65536 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := loadExampleConfig(t)
			tc.change(cfg)
			checkInvalidConfig(t, cfg, tc.field)
		})
	}
}

func checkInvalidConfig(t *testing.T, cfg *config.Config, path string) {
	t.Helper()
	err := cfg.ValidateConfig()
	if err == nil || !strings.HasPrefix(err.Error(), path+":") {
		t.Fatalf("expected validation error at %s, got %v", path, err)
	}
	if strings.Contains(err.Error(), "private-value") {
		t.Fatal("validation error exposed the DSN")
	}
}

func TestConnectorFormat(t *testing.T) {
	cfg := loadExampleConfig(t)
	second := cfg.Connectors[0]
	second.Name = "other"
	cfg.Connectors = append(cfg.Connectors, second)
	for _, format := range []string{"unknown-secret", "JSON", " "} {
		cfg.Connectors[1].Serialization.Format = format
		err := cfg.ValidateConfig()
		if err == nil || !strings.Contains(err.Error(), "connectors[1].serialization.format") || strings.Contains(err.Error(), "unknown-secret") {
			t.Fatalf("unexpected validation error: %v", err)
		}
	}
}

func TestAvroConfig(t *testing.T) {
	cfg := loadExampleConfig(t)
	other := cfg.Connectors[0]
	other.Name = "avro"
	other.Sink.TopicTemplate = "commerce.{{aggregate_type}}.events.v2"
	mapping := config.SchemaMapping{Topic: "commerce.order.events.v2", EventType: "OrderPaid", EventVersion: 1, Subject: "payments", Revision: 1}
	other.Serialization = config.Serialization{Format: "avro", SchemaRegistry: config.SchemaRegistry{URL: "http://127.0.0.1:1"}, Mappings: []config.SchemaMapping{mapping}}
	cfg.Connectors = append(cfg.Connectors, other)
	if err := cfg.ValidateConfig(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*config.Serialization){
		func(s *config.Serialization) { s.SchemaRegistry.URL = "bad" },
		func(s *config.Serialization) { s.SchemaRegistry.AutoRegister = true },
		func(s *config.Serialization) { s.Mappings = nil },
		func(s *config.Serialization) { s.Mappings = append(s.Mappings, mapping) },
		func(s *config.Serialization) { s.Mappings[0].Revision = 0 },
		func(s *config.Serialization) { s.Mappings[0].EventVersion = 0 },
		func(s *config.Serialization) { s.Mappings[0].Subject = "" },
		func(s *config.Serialization) { s.Mappings[0].Topic = "other" },
	} {
		settings := other.Serialization
		settings.Mappings = []config.SchemaMapping{mapping}
		change(&settings)
		cfg.Connectors[1].Serialization = settings
		if err := cfg.ValidateConfig(); err == nil {
			t.Fatal("accepted invalid writer settings")
		}
	}
	cfg.Connectors[1] = other
	cfg.Connectors[0].Sink.TopicTemplate = "commerce.{{aggregate_type}}"
	if err := cfg.ValidateConfig(); err == nil || !strings.Contains(err.Error(), "conflicts") {
		t.Fatalf("expected mixed format error, got %v", err)
	}
}
