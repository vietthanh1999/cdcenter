package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// EnsurePublication creates a missing insert-only publication or checks an
// existing one. It never alters or drops a publication owned by an operator.
func (c *Connections) EnsurePublication(ctx context.Context, name, table string) error {
	schema, relation, ok := strings.Cut(table, ".")
	if !ok || strings.Contains(relation, ".") || !isValidName(schema) || !isValidName(relation) {
		return errors.New("postgres: expected a schema-qualified outbox table")
	}
	if !isValidName(name) {
		return errors.New("postgres: invalid publication name")
	}

	// Verify newly created scope before commit so an unsupported table (such
	// as a partitioned parent) cannot leave a broader publication behind.
	err := pgx.BeginFunc(ctx, c.sql, func(tx pgx.Tx) error {
		err := checkPublication(ctx, tx, name, schema, relation)
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		stmt := "CREATE PUBLICATION " + pgx.Identifier{name}.Sanitize() +
			" FOR TABLE ONLY " + pgx.Identifier{schema, relation}.Sanitize() +
			" WITH (publish = 'insert')"
		if _, err := tx.Exec(ctx, stmt); err != nil {
			return err
		}
		return checkPublication(ctx, tx, name, schema, relation)
	})
	if err == nil || errors.Is(err, errIncompatiblePublication) {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var dbErr *pgconn.PgError
	if errors.As(err, &dbErr) {
		switch dbErr.Code {
		case "42501":
			return errors.New("postgres: insufficient privileges for outbox publication (SQLSTATE 42501)")
		case "42P01", "3F000":
			return errors.New("postgres: outbox table or schema does not exist")
		}
		return fmt.Errorf("postgres: publication setup failed (SQLSTATE %s)", dbErr.Code)
	}
	return errors.New("postgres: publication setup failed")
}

// PostgreSQL truncates identifiers longer than 63 bytes in standard builds.
// Reject them before lookup or DDL to avoid matching a different object.
func isValidName(s string) bool {
	return strings.TrimSpace(s) != "" && len(s) <= 63 && !strings.ContainsRune(s, 0)
}

var errIncompatiblePublication = errors.New("postgres: incompatible outbox publication")

func checkPublication(ctx context.Context, tx pgx.Tx, name, schema, relation string) error {
	// Inspect declared membership, including schema rules which could admit
	// future tables even if the current list of effective tables looks right.
	const query = `
		SELECT p.pubinsert AND NOT (p.pubupdate OR p.pubdelete OR p.pubtruncate),
		       p.puballtables OR EXISTS (
		           SELECT FROM pg_catalog.pg_publication_namespace WHERE pnpubid = p.oid
		       ),
		       (SELECT count(*) FROM pg_catalog.pg_publication_rel WHERE prpubid = p.oid),
		       r.prrelid IS NOT NULL, r.prqual IS NOT NULL, r.prattrs IS NOT NULL
		FROM pg_catalog.pg_publication p
		LEFT JOIN pg_catalog.pg_publication_rel r ON r.prpubid = p.oid
		    AND r.prrelid = (
		        SELECT c.oid FROM pg_catalog.pg_class c
		        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		        WHERE n.nspname = $2 AND c.relname = $3 AND c.relkind = 'r'
		    )
		WHERE p.pubname = $1`
	var insertOnly, broad, matches, filtered, projected bool
	var count int
	err := tx.QueryRow(ctx, query, name, schema, relation).Scan(&insertOnly, &broad, &count, &matches, &filtered, &projected)
	if err != nil {
		return err
	}
	switch {
	case !insertOnly:
		return fmt.Errorf("%w: expected INSERT only", errIncompatiblePublication)
	case broad || count != 1:
		return fmt.Errorf("%w: expected one explicit table", errIncompatiblePublication)
	case !matches:
		return fmt.Errorf("%w: expected the configured ordinary outbox table", errIncompatiblePublication)
	case filtered || projected:
		return fmt.Errorf("%w: row filters and column lists are unsupported", errIncompatiblePublication)
	}
	return nil
}
