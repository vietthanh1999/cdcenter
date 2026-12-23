// Package encoding serializes outbox events independently of the delivery transport.
package encoding

import (
	"context"
	"encoding/json"

	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/outbox"
)

// Encoder produces only the value. Topic is available for topic-specific schemas.
type Encoder func(ctx context.Context, topic string, event outbox.Event) ([]byte, error)

// ResolveEncoder selects a connector's encoder without opening network connections.
func ResolveEncoder(settings config.Serialization) (Encoder, error) {
	if err := settings.ValidateFormat(); err != nil {
		return nil, err
	}
	if settings.Format == "avro" {
		return buildAvroEncoder(settings)
	}
	return encodeJSONValue, nil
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
