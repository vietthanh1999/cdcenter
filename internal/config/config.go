// Package config loads CDConnector connector and metrics settings.
package config

import "time"

type Config struct {
	Connectors []Connector `yaml:"connectors"`
	Metrics    Metrics     `yaml:"metrics"`
}

type Connector struct {
	Name          string        `yaml:"name"`
	Source        Source        `yaml:"source"`
	Outbox        Outbox        `yaml:"outbox"`
	Pipeline      Pipeline      `yaml:"pipeline"`
	Serialization Serialization `yaml:"serialization"`
	Sink          Sink          `yaml:"sink"`
	Delivery      Delivery      `yaml:"delivery"`
}

type Source struct {
	Type        string `yaml:"type"`
	DSN         string `yaml:"dsn"`
	Slot        string `yaml:"slot"`
	Publication string `yaml:"publication"`
	Table       string `yaml:"table"`
}

// Outbox maps logical event fields to physical columns in the source table.
type Outbox struct {
	ID            string `yaml:"id"`
	AggregateType string `yaml:"aggregate_type"`
	AggregateID   string `yaml:"aggregate_id"`
	EventType     string `yaml:"event_type"`
	EventVersion  string `yaml:"event_version"`
	Payload       string `yaml:"payload"`
	Headers       string `yaml:"headers"`
	Timestamp     string `yaml:"timestamp"`
}

type Pipeline struct {
	Workers    int `yaml:"workers"`
	BufferSize int `yaml:"buffer_size"`
}

type Serialization struct {
	Format         string          `yaml:"format"`
	SchemaRegistry SchemaRegistry  `yaml:"schema_registry"`
	Mappings       []SchemaMapping `yaml:"mappings"`
}

type SchemaRegistry struct {
	URL          string `yaml:"url"`
	AutoRegister bool   `yaml:"auto_register"`
}

type SchemaMapping struct {
	Topic        string `yaml:"topic"`
	EventType    string `yaml:"event_type"`
	EventVersion int64  `yaml:"event_version"`
	Subject      string `yaml:"subject"`
	Revision     int    `yaml:"revision"`
}

type Sink struct {
	Type          string   `yaml:"type"`
	Brokers       []string `yaml:"brokers"`
	TopicTemplate string   `yaml:"topic_template"`
	PartitionKey  string   `yaml:"partition_key"`
	Producer      Producer `yaml:"producer"`
}

type Producer struct {
	BatchSize   int           `yaml:"batch_size"`
	Linger      time.Duration `yaml:"linger"`
	Compression string        `yaml:"compression"`
	Acks        string        `yaml:"acks"`
}

type Delivery struct {
	Guarantee string `yaml:"guarantee"`
}

type Metrics struct {
	Enabled bool `yaml:"enabled"`
	Port    int  `yaml:"port"`
}
