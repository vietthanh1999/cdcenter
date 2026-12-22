// Package config loads CDCenter connector and metrics settings.
package config

import "time"

type Config struct {
	Connectors []Connector `yaml:"connectors"`
	Metrics    Metrics     `yaml:"metrics"`
}

type Connector struct {
	Name     string   `yaml:"name"`
	Source   Source   `yaml:"source"`
	Pipeline Pipeline `yaml:"pipeline"`
	Sink     Sink     `yaml:"sink"`
	Delivery Delivery `yaml:"delivery"`
}

type Source struct {
	Type        string   `yaml:"type"`
	DSN         string   `yaml:"dsn"`
	Slot        string   `yaml:"slot"`
	Publication string   `yaml:"publication"`
	Tables      []string `yaml:"tables"`
}

type Pipeline struct {
	Workers    int `yaml:"workers"`
	BufferSize int `yaml:"buffer_size"`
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
