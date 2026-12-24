package postgres

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/outbox"
)

// EventBatch keeps source coordinates separate from the application events.
type EventBatch struct {
	XID    uint32        `json:"-"`
	EndLSN pglogrepl.LSN `json:"-"`
	Events []outbox.Event
}

// ReadEvents validates a committed transaction in full before calling handle.
// Mapping errors stop the stream without publishing a prefix or advancing the slot.
func (c *Connections) ReadEvents(ctx context.Context, source config.Source, fields config.Outbox, limits TransactionLimits, progress *checkpoint.Manager, handle func(context.Context, EventBatch) error) error {
	if handle == nil {
		return errors.New("postgres: missing event handler")
	}
	return c.ReadTransactions(ctx, source, fields, limits, progress, func(ctx context.Context, tx Transaction) error {
		batch, err := tx.buildEvents(ctx)
		if err != nil {
			return err
		}
		return handle(ctx, batch)
	})
}

func (tx Transaction) buildEvents(ctx context.Context) (EventBatch, error) {
	events := make([]outbox.Event, len(tx.Rows))
	for i, row := range tx.Rows {
		if err := ctx.Err(); err != nil {
			return EventBatch{}, err
		}
		event, err := row.buildEvent()
		if err != nil {
			return EventBatch{}, fmt.Errorf("postgres: outbox row %d: %w", i+1, err)
		}
		events[i] = event
	}
	return EventBatch{XID: tx.XID, EndLSN: tx.EndLSN, Events: events}, nil
}

func (r OutboxRow) buildEvent() (outbox.Event, error) {
	version, err := strconv.ParseInt(string(r.EventVersion), 10, 64)
	if err != nil {
		return outbox.Event{}, errors.New("outbox.event_version: expected a positive integer")
	}
	var timestamp pgtype.Timestamptz
	if err := timestamp.Scan(string(r.Timestamp)); err != nil || !timestamp.Valid || timestamp.InfinityModifier != pgtype.Finite {
		return outbox.Event{}, errors.New("outbox.timestamp: expected a finite timestamptz")
	}
	headers, err := outbox.ParseHeaders(r.Headers)
	if err != nil {
		return outbox.Event{}, err
	}
	event := outbox.Event{
		ID: string(r.ID), AggregateType: string(r.AggregateType), AggregateID: string(r.AggregateID),
		EventType: string(r.EventType), EventVersion: version, OccurredAt: timestamp.Time.UTC(),
		Payload: bytes.Clone(r.Payload), Headers: headers,
	}
	if err := event.ValidateEvent(); err != nil {
		return outbox.Event{}, err
	}
	return event, nil
}
