package config

import (
	"errors"
	"fmt"
	"strings"
)

// Validate checks the expanded configuration without contacting external services.
// Errors identify fields by their YAML paths and never include configured values.
func (cfg *Config) Validate() error {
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
		if err := c.validate(); err != nil {
			return fmt.Errorf("connectors[%d].%w", i, err)
		}
	}
	if cfg.Metrics.Enabled && (cfg.Metrics.Port < 1 || cfg.Metrics.Port > 65535) {
		return errors.New("metrics.port: must be between 1 and 65535 when metrics are enabled")
	}
	return nil
}

func (c Connector) validate() error {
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
	if err := validateList("source.tables", c.Source.Tables); err != nil {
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
	if err := validateList("sink.brokers", c.Sink.Brokers); err != nil {
		return err
	}
	switch {
	case strings.TrimSpace(c.Sink.TopicTemplate) == "":
		return errors.New("sink.topic_template: required")
	case strings.TrimSpace(c.Sink.PartitionKey) == "":
		return errors.New("sink.partition_key: required")
	case c.Sink.Producer.BatchSize <= 0:
		return errors.New("sink.producer.batch_size: must be positive")
	case c.Sink.Producer.Linger < 0:
		return errors.New("sink.producer.linger: cannot be negative")
	case c.Sink.Producer.Acks != "all":
		return errors.New("sink.producer.acks: must be all")
	case c.Delivery.Guarantee != "at_least_once":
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
