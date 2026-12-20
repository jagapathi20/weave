package meta

import (
	"context"
	"embed"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
)

//go:embed migrations/*.sql
var migrationFS embed.FS

// migrationLockKey is an arbitrary constant that identifies "the weave
// migration lock" among Postgres advisory locks.
const migrationLockKey int64 = 7294650331

type migration struct {
	version int
	name    string
	sql     string
}

// loadMigrations reads the embedded files. File names are
// "<version>_<name>.sql", e.g. 0001_init.sql, applied in version order.
func loadMigrations() ([]migration, error) {
	entries, err := migrationFS.ReadDir("migrations")
	if err != nil {
		return nil, err
	}
	var out []migration
	for _, e := range entries {
		name := strings.TrimSuffix(e.Name(), ".sql")
		prefix, _, ok := strings.Cut(name, "_")
		v, convErr := strconv.Atoi(prefix)
		if !ok || convErr != nil {
			return nil, fmt.Errorf("meta: bad migration file name %q (want 0001_name.sql)", e.Name())
		}
		body, err := migrationFS.ReadFile("migrations/" + e.Name())
		if err != nil {
			return nil, err
		}
		out = append(out, migration{version: v, name: name, sql: string(body)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].version < out[j].version })
	return out, nil
}

// Migrate brings the database schema up to date. It is idempotent and safe
// to call from several server instances starting at the same moment.
func (s *Store) Migrate(ctx context.Context) error {
	migs, err := loadMigrations()
	if err != nil {
		return err
	}
	return s.migrate(ctx, migs)
}

func (s *Store) migrate(ctx context.Context, migs []migration) error {
	for _, m := range migs {
		applied, err := s.applyOne(ctx, m)
		if err != nil {
			return fmt.Errorf("meta: migration %s failed: %w", m.name, err)
		}
		if applied {
			slog.Info("meta: applied migration", "name", m.name)
		}
	}
	return nil
}

// applyOne runs a single migration inside ONE transaction:
//
//  1. take a transaction-level advisory lock: other instances that start at
//     the same time wait here until this transaction ends;
//  2. make sure the bookkeeping table exists (inside the lock, because two
//     concurrent CREATE TABLE IF NOT EXISTS can still collide);
//  3. if this version is already recorded, stop (the other instance did it);
//  4. otherwise run the SQL and record the version.
//
// Postgres DDL is transactional, so a migration that fails half way leaves
// NO trace: everything it did is rolled back together with the version row.
//
// The lock is the transaction-level kind (pg_advisory_xact_lock), not the
// session-level kind, on purpose: session locks are unreliable through
// poolers in transaction mode, where consecutive statements of one client
// may run on different server connections.
func (s *Store) applyOne(ctx context.Context, m migration) (bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx) // no-op after a successful Commit

	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", migrationLockKey); err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version    INTEGER     PRIMARY KEY,
		name       TEXT        NOT NULL,
		applied_at TIMESTAMPTZ NOT NULL DEFAULT now())`); err != nil {
		return false, err
	}

	var done bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)", m.version).Scan(&done); err != nil {
		return false, err
	}
	if done {
		return false, tx.Commit(ctx)
	}

	// No arguments, so pgx uses the simple protocol, which (unlike the
	// extended protocol) allows a file with many statements.
	if _, err := tx.Exec(ctx, m.sql); err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, "INSERT INTO schema_migrations (version, name) VALUES ($1, $2)", m.version, m.name); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}
