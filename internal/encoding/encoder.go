// Package encoding serializes outbox events independently of the delivery transport.
package encoding

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/vietthanh1999/cdconnector/internal/outbox"
)

const DefaultFormat = "json"

// Encoder produces only the value. Topic is available for topic-specific schemas.
type Encoder func(ctx context.Context, topic string, event outbox.Event) ([]byte, error)

// ResolveEncoder selects a connector's encoder without opening network connections.
func ResolveEncoder(format string) (Encoder, error) {
	switch format {
	case "", DefaultFormat:
		return encodeJSONValue, nil
	default:
		return nil, errors.New("serialization.format: expected json")
	}
}

func encodeJSONValue(ctx context.Context, _ string, event outbox.Event) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	event.OccurredAt = event.OccurredAt.UTC()
	if err := event.ValidateEvent(); err != nil {
		return nil, err
	}
	// Event's JSON tags exclude headers. RawMessage embeds payload numbers verbatim.
	return json.Marshal(event)
}
