package encoding

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/hamba/avro/v2"

	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/outbox"
	"github.com/vietthanh1999/cdconnector/internal/schemaregistry"
)

var errIncompatible = errors.New("avro: event incompatible with pinned writer")

func buildAvroEncoder(settings config.Serialization) (Encoder, error) {
	registry, err := schemaregistry.OpenRegistry(settings.SchemaRegistry.URL)
	if err != nil {
		return nil, err
	}
	writers := make(map[config.EventRoute]schemaregistry.Revision, len(settings.Mappings))
	for _, m := range settings.Mappings {
		route := config.EventRoute{Topic: m.Topic, EventType: m.EventType, EventVersion: m.EventVersion}
		writers[route] = schemaregistry.Revision{Subject: m.Subject, Version: m.Revision}
	}
	return func(ctx context.Context, topic string, event outbox.Event) ([]byte, error) {
		event.OccurredAt = event.OccurredAt.UTC()
		if err := event.ValidateEvent(); err != nil {
			return nil, err
		}
		route := config.EventRoute{Topic: topic, EventType: event.EventType, EventVersion: event.EventVersion}
		revision, ok := writers[route]
		if !ok {
			return nil, schemaregistry.ErrInvalid
		}
		writer, err := registry.ResolveWriter(ctx, revision)
		if err != nil {
			return nil, err
		}
		return encodeAvroEvent(writer, event)
	}, nil
}

func encodeAvroEvent(writer schemaregistry.Writer, event outbox.Event) ([]byte, error) {
	decoder := json.NewDecoder(bytes.NewReader(event.Payload))
	decoder.UseNumber()
	payload, err := decodePayloadValue(decoder)
	if err != nil {
		return nil, errIncompatible
	}
	fields := map[string]any{
		"event_id": event.ID, "event_type": event.EventType, "event_version": event.EventVersion,
		"aggregate_type": event.AggregateType, "aggregate_id": event.AggregateID,
		"occurred_at": event.OccurredAt.Format(time.RFC3339Nano), "payload": payload,
	}
	value, err := mapAvroValue(writer.Schema, fields)
	if err != nil {
		return nil, err
	}
	data, err := avro.Marshal(writer.Schema, value)
	if err != nil {
		return nil, errIncompatible
	}
	frame := make([]byte, 5, len(data)+5)
	binary.BigEndian.PutUint32(frame[1:], writer.ID)
	return append(frame, data...), nil
}

// mapAvroValue only accepts exact conversions. A record cannot silently lose
// unknown JSON fields or supply zero values for missing ones.
func mapAvroValue(schema avro.Schema, value any) (any, error) {
	switch s := schema.(type) {
	case *avro.RefSchema:
		return mapAvroValue(s.Schema(), value)
	case *avro.RecordSchema:
		fields, ok := value.(map[string]any)
		if !ok || len(fields) != len(s.Fields()) {
			return nil, errIncompatible
		}
		for _, field := range s.Fields() {
			raw, ok := fields[field.Name()]
			if !ok {
				return nil, errIncompatible
			}
			typed, err := mapAvroValue(field.Type(), raw)
			if err != nil {
				return nil, err
			}
			fields[field.Name()] = typed
		}
		return fields, nil
	case *avro.ArraySchema:
		items, ok := value.([]any)
		if !ok {
			return nil, errIncompatible
		}
		for i, item := range items {
			typed, err := mapAvroValue(s.Items(), item)
			if err != nil {
				return nil, err
			}
			items[i] = typed
		}
		return items, nil
	case *avro.PrimitiveSchema:
		if s.Logical() != nil {
			return nil, errIncompatible
		}
		return convertPrimitiveValue(s.Type(), value)
	}
	return nil, errIncompatible
}

func convertPrimitiveValue(kind avro.Type, value any) (any, error) {
	switch v := value.(type) {
	case string:
		if kind == avro.String {
			return v, nil
		}
	case bool:
		if kind == avro.Boolean {
			return v, nil
		}
	case int64:
		if kind == avro.Long {
			return v, nil
		}
	case json.Number:
		n, err := v.Int64()
		if err != nil {
			return nil, errIncompatible
		}
		if kind == avro.Long {
			return n, nil
		}
		if kind == avro.Int && n >= math.MinInt32 && n <= math.MaxInt32 {
			return int32(n), nil
		}
	}
	return nil, errIncompatible
}
