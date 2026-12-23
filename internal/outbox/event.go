// Package outbox defines application events independently of replication and delivery.
package outbox

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

// Event contains application data only. Headers travel separately from the value.
type Event struct {
	ID            string            `json:"event_id"`
	AggregateType string            `json:"aggregate_type"`
	AggregateID   string            `json:"aggregate_id"`
	EventType     string            `json:"event_type"`
	EventVersion  int64             `json:"event_version"`
	OccurredAt    time.Time         `json:"occurred_at"`
	Payload       json.RawMessage   `json:"payload"`
	Headers       map[string]string `json:"-"`
}

// ValidateEvent checks the envelope without interpreting the application's payload.
func (e Event) ValidateEvent() error {
	for _, f := range []struct{ name, value string }{
		{"id", e.ID}, {"aggregate_type", e.AggregateType}, {"aggregate_id", e.AggregateID}, {"event_type", e.EventType},
	} {
		if strings.TrimSpace(f.value) == "" || !utf8.ValidString(f.value) {
			return fmt.Errorf("outbox.%s: expected nonblank UTF-8 text", f.name)
		}
	}
	if e.EventVersion <= 0 {
		return errors.New("outbox.event_version: expected a positive integer")
	}
	if e.OccurredAt.IsZero() || e.OccurredAt.Year() < 1 || e.OccurredAt.Year() > 9999 {
		return errors.New("outbox.timestamp: expected a valid application timestamp")
	}
	if !utf8.Valid(e.Payload) || !json.Valid(e.Payload) || bytes.Equal(bytes.TrimSpace(e.Payload), []byte("null")) {
		return errors.New("outbox.payload: expected a non-null JSON value")
	}
	return nil
}

// ParseHeaders accepts SQL NULL or a JSON object with distinct string keys and
// string values. Decoding directly into map[string]string would accept null values.
func ParseHeaders(raw []byte) (map[string]string, error) {
	if raw == nil {
		return nil, nil
	}
	invalid := errors.New("outbox.headers: expected a JSON object with distinct nonblank keys and string values")
	if !utf8.Valid(raw) || !json.Valid(raw) {
		return nil, invalid
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	if token, err := dec.Token(); err != nil || token != json.Delim('{') {
		return nil, invalid
	}
	headers := make(map[string]string)
	for dec.More() {
		key, err := dec.Token()
		name, ok := key.(string)
		if err != nil || !ok || strings.TrimSpace(name) == "" {
			return nil, invalid
		}
		if _, exists := headers[name]; exists {
			return nil, invalid
		}
		token, err := dec.Token()
		value, ok := token.(string)
		if err != nil || !ok {
			return nil, invalid
		}
		headers[name] = value
	}
	return headers, nil
}
