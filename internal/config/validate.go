package config

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
)

// ValidateConfig checks the expanded configuration without contacting external services.
// Errors identify fields by their YAML paths and never include configured values.
func (cfg *Config) ValidateConfig() error {
	if len(cfg.Connectors) == 0 {
		return errors.New("connectors: at least one connector is required")
	}
	names := make(map[string]int, len(cfg.Connectors))
	for i, c := range cfg.Connectors {
		name := strings.TrimSpace(c.Name)
		if name == "" {
			return fmt.Errorf("connectors[%d].name: required", i)
		}
		if first, exists := names[name]; exists {
			return fmt.Errorf("connectors[%d].name: duplicate of connectors[%d].name", i, first)
		}
		names[name] = i
		if err := c.validateConnector(); err != nil {
			return fmt.Errorf("connectors[%d].%w", i, err)
		}
	}
	if err := validateTopicFormats(cfg.Connectors); err != nil {
		return err
	}
	if cfg.Metrics.Enabled && (cfg.Metrics.Port < 1 || cfg.Metrics.Port > 65535) {
		return errors.New("metrics.port: must be between 1 and 65535 when metrics are enabled")
	}
	return nil
}

func (c Connector) validateConnector() error {
	switch {
	case c.Source.Type != "postgres":
		return errors.New("source.type: must be postgres")
	case strings.TrimSpace(c.Source.DSN) == "":
		return errors.New("source.dsn: required")
	case strings.TrimSpace(c.Source.Slot) == "":
		return errors.New("source.slot: required")
	case strings.TrimSpace(c.Source.Publication) == "":
		return errors.New("source.publication: required")
	}
	if !qualifiedTable.MatchString(c.Source.Table) {
		return errors.New("source.table: expected one schema-qualified outbox table")
	}
	if err := c.Outbox.ValidateMapping(); err != nil {
		return err
	}
	switch {
	case c.Pipeline.Workers <= 0:
		return errors.New("pipeline.workers: must be positive")
	case c.Pipeline.BufferSize <= 0:
		return errors.New("pipeline.buffer_size: must be positive")
	case c.Sink.Type != "kafka":
		return errors.New("sink.type: must be kafka")
	}
	if err := c.Serialization.ValidateFormat(); err != nil {
		return err
	}
	if err := c.Sink.ValidateProducer(); err != nil {
		return err
	}
	if c.Delivery.Guarantee != "at_least_once" {
		return errors.New("delivery.guarantee: must be at_least_once")
	}
	return nil
}

func validateList(path string, values []string) error {
	if len(values) == 0 {
		return fmt.Errorf("%s: at least one entry is required", path)
	}
	for i, value := range values {
		if strings.TrimSpace(value) == "" {
			return fmt.Errorf("%s[%d]: cannot be blank", path, i)
		}
	}
	return nil
}

const identifier = `[a-zA-Z_][a-zA-Z0-9_]*`

var (
	qualifiedTable = regexp.MustCompile("^" + identifier + "[.]" + identifier + "$")
	columnName     = regexp.MustCompile("^" + identifier + "$")
)

// ValidateMapping checks the configured names independently of database metadata.
func (o Outbox) ValidateMapping() error {
	fields := []struct{ key, column string }{
		{"id", o.ID}, {"aggregate_type", o.AggregateType}, {"aggregate_id", o.AggregateID},
		{"event_type", o.EventType}, {"event_version", o.EventVersion},
		{"payload", o.Payload}, {"timestamp", o.Timestamp}, {"headers", o.Headers},
	}
	seen := make(map[string]string)
	for _, field := range fields {
		if field.key == "headers" && field.column == "" {
			continue
		}
		if !columnName.MatchString(field.column) {
			return fmt.Errorf("outbox.%s: expected a column name", field.key)
		}
		if prior, ok := seen[field.column]; ok {
			return fmt.Errorf("outbox.%s: same column as outbox.%s", field.key, prior)
		}
		seen[field.column] = field.key
	}
	return nil
}

// ListCompressionModes includes the omitted setting, which disables compression.
func ListCompressionModes() []string {
	return []string{"", "none", "gzip", "snappy", "lz4", "zstd"}
}

// ValidateProducer checks the key and transport settings shared by offline validation and startup.
func (s Sink) ValidateProducer() error {
	if err := validateList("sink.brokers", s.Brokers); err != nil {
		return err
	}
	p := s.Producer
	switch {
	case s.PartitionKey != "aggregate_id":
		return errors.New("sink.partition_key: must be aggregate_id")
	case p.BatchSize < 512 || p.BatchSize > 100<<20:
		return errors.New("sink.producer.batch_size: expected 512 to 104857600 bytes")
	case p.Linger < 0 || p.Linger > time.Minute:
		return errors.New("sink.producer.linger: expected 0 to 1m")
	case p.Acks != "all":
		return errors.New("sink.producer.acks: must be all")
	}
	modes := ListCompressionModes()
	if !slices.Contains(modes, p.Compression) {
		return fmt.Errorf("sink.producer.compression: expected one of %s", strings.Join(modes[1:], ", "))
	}
	return nil
}
