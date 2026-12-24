package config

import (
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/vietthanh1999/cdconnector/internal/routing"
)

const DefaultFormat = "json"

type EventRoute struct {
	Topic        string
	EventType    string
	EventVersion int64
}

// ValidateRegistryEndpoint checks the URL locally without echoing credentials.
func ValidateRegistryEndpoint(endpoint string) error {
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery {
		return errors.New("serialization.schema_registry.url: expected an HTTP(S) base URL")
	}
	return nil
}

// ValidateFormat checks only local settings. Registry lookups happen on delivery.
func (s Serialization) ValidateFormat() error {
	switch s.Format {
	case "", DefaultFormat:
		if s.SchemaRegistry != (SchemaRegistry{}) || len(s.Mappings) > 0 {
			return errors.New("serialization.format: registry settings require avro")
		}
		return nil
	case "avro":
	default:
		return errors.New("serialization.format: expected json or avro")
	}
	if err := ValidateRegistryEndpoint(s.SchemaRegistry.URL); err != nil {
		return err
	}
	if s.SchemaRegistry.AutoRegister {
		return errors.New("serialization.schema_registry.auto_register: must be false")
	}
	if len(s.Mappings) == 0 {
		return errors.New("serialization.mappings: required for avro")
	}
	seen := make(map[EventRoute]bool)
	for i, m := range s.Mappings {
		key := EventRoute{m.Topic, m.EventType, m.EventVersion}
		if seen[key] || strings.TrimSpace(m.Topic) == "" || strings.TrimSpace(m.EventType) == "" || m.EventVersion <= 0 ||
			strings.TrimSpace(m.Subject) == "" || m.Subject == "." || m.Subject == ".." || m.Revision <= 0 {
			return fmt.Errorf("serialization.mappings[%d]: expected a unique route and a pinned writer", i)
		}
		seen[key] = true
	}
	return nil
}

// Avro destinations are explicitly enumerated. Test each against every JSON
// template, including differently spelled templates that reach the same topic.
func validateTopicFormats(connectors []Connector) error {
	templates := make([]routing.TopicTemplate, len(connectors))
	for i, c := range connectors {
		template, err := routing.ParseTopicTemplate(c.Sink.TopicTemplate)
		if err != nil {
			return fmt.Errorf("connectors[%d].%w", i, err)
		}
		templates[i] = template
	}
	for i, c := range connectors {
		for j, m := range c.Serialization.Mappings {
			if !templates[i].MatchesTopic(m.Topic) {
				return fmt.Errorf("connectors[%d].serialization.mappings[%d].topic: outside topic template", i, j)
			}
			for k, other := range connectors {
				if other.Serialization.Format != "avro" && templates[k].MatchesTopic(m.Topic) {
					return fmt.Errorf("connectors[%d].serialization.mappings[%d].topic: conflicts with JSON connector %d", i, j, k)
				}
			}
		}
	}
	return nil
}
