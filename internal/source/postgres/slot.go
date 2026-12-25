package postgres

import (
	"context"
	"errors"
	"fmt"
	"regexp"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var slotName = regexp.MustCompile(`^[a-z0-9_]{1,63}$`)

// ErrSlotMissing signals that recovery needs an operator to reconcile history.
var ErrSlotMissing = errors.New("postgres: replication slot missing, reconcile retained history before provisioning")

// EnsureSlot provisions a persistent pgoutput slot on first setup. On reconnect
// use ReadSlotPosition instead so a missing slot cannot silently skip history.
func (c *Connections) EnsureSlot(ctx context.Context, name string) (pglogrepl.LSN, error) {
	position, err := c.ReadSlotPosition(ctx, name)
	if !errors.Is(err, ErrSlotMissing) {
		return position, err
	}

	// pglogrepl interpolates the identifier into a replication command.
	_, err = pglogrepl.CreateReplicationSlot(ctx, c.replication, pgx.Identifier{name}.Sanitize(), "pgoutput",
		pglogrepl.CreateReplicationSlotOptions{Mode: pglogrepl.LogicalReplication, SnapshotAction: "NOEXPORT_SNAPSHOT"})
	if err != nil {
		var pgErr *pgconn.PgError
		// Another initializer may have created the slot after our lookup.
		if !errors.As(err, &pgErr) || pgErr.Code != "42710" {
			return 0, formatSlotError(ctx, "create", err)
		}
	}
	return c.ReadSlotPosition(ctx, name)
}

// ReadSlotPosition reads the confirmed flush LSN without acquiring or advancing the slot.
func (c *Connections) ReadSlotPosition(ctx context.Context, name string) (pglogrepl.LSN, error) {
	if !slotName.MatchString(name) {
		return 0, errors.New("postgres: expected 1-63 lowercase letters, digits or underscores in slot name")
	}
	// Optional catalog columns vary by server version. JSON lookup keeps
	// PostgreSQL 15 compatible with the additional checks on newer servers.
	const query = `
		SELECT slot_type, coalesce(plugin, ''), database IS NOT DISTINCT FROM current_database(),
		       temporary, active, coalesce(wal_status, ''), restart_lsn IS NOT NULL,
		       coalesce(confirmed_flush_lsn::text, ''),
		       (to_jsonb(s)->>'invalidation_reason') IS NOT NULL OR
		         coalesce((to_jsonb(s)->>'conflicting')::boolean, false),
		       coalesce((to_jsonb(s)->>'synced')::boolean, false)
		FROM pg_catalog.pg_replication_slots s WHERE slot_name = $1`
	var s slotState
	err := c.sql.QueryRow(ctx, query, name).Scan(&s.kind, &s.plugin, &s.sameDatabase,
		&s.temporary, &s.active, &s.wal, &s.hasRestart, &s.confirmed, &s.invalid, &s.synced)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrSlotMissing
	}
	if err != nil {
		return 0, formatSlotError(ctx, "inspect", err)
	}
	return s.resolvePosition()
}

type slotState struct {
	kind, plugin, wal, confirmed                                 string
	sameDatabase, temporary, active, hasRestart, invalid, synced bool
}

func (s slotState) resolvePosition() (pglogrepl.LSN, error) {
	switch {
	case s.kind != "logical":
		return 0, errors.New("postgres: expected a logical slot, select another slot name")
	case s.plugin != "pgoutput":
		return 0, errors.New("postgres: incompatible slot plugin, select a pgoutput slot")
	case !s.sameDatabase:
		return 0, errors.New("postgres: slot belongs to another database, verify the connector DSN")
	case s.temporary:
		return 0, errors.New("postgres: temporary slot, select a persistent slot")
	case s.synced:
		return 0, errors.New("postgres: synchronized standby slot, connect to the primary")
	case s.active:
		// The server can hold a slot briefly after its consumer disconnects.
		return 0, fmt.Errorf("postgres: active slot, check the existing replication consumer (%w)", ErrTransient)
	case s.invalid || !s.hasRestart || (s.wal != "reserved" && s.wal != "extended"):
		return 0, errors.New("postgres: invalid slot or WAL is not reserved, check retained WAL and reconcile history")
	}
	lsn, err := pglogrepl.ParseLSN(s.confirmed)
	if err != nil || lsn == 0 {
		return 0, errors.New("postgres: invalid confirmed_flush_lsn, verify slot progress before recovery")
	}
	return lsn, nil
}

func formatSlotError(ctx context.Context, operation string, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return formatConnectionLoss(fmt.Errorf("postgres: cannot %s replication slot (SQLSTATE %s), check privileges and slot capacity", operation, pgErr.Code), err)
	}
	return formatConnectionLoss(fmt.Errorf("postgres: cannot %s replication slot, check the connection", operation), err)
}
