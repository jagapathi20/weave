// Package meta is the Postgres-backed store for document METADATA: who owns a
// document, who else may open it and how, per-document settings, timestamps.
//
// The document CONTENT (the CRDT snapshot) is deliberately not here. It is a
// large blob that is overwritten again and again, which Postgres handles badly
// (MVCC keeps old row versions until vacuum); it lives in the store package
// (R2 + Redis cache).
package meta

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Sentinel errors. Callers branch on them with errors.Is; the raw Postgres
// error codes never leak out of this package.
var (
	ErrNotFound = errors.New("meta: not found")
	ErrConflict = errors.New("meta: already exists")
	ErrInvalid  = errors.New("meta: invalid input")
)

// Store is the repository. It is safe for concurrent use.
type Store struct {
	pool *pgxpool.Pool
}

type Option func(*pgxpool.Config)

// WithSchema pins every connection to one Postgres schema (via search_path).
// Used by tests to get an isolated, throw-away copy of the tables inside one
// shared database; production leaves it unset.
func WithSchema(schema string) Option {
	return func(c *pgxpool.Config) {
		c.ConnConfig.RuntimeParams["search_path"] = schema
	}
}

// Open connects to Postgres and verifies the connection.
//
// Query mode: pgx normally prepares and caches NAMED statements on each
// connection. Poolers in "transaction" mode (such as Neon's -pooler endpoint,
// which is PgBouncer) hand a different server connection to each transaction,
// so a named statement prepared earlier may not exist (or already exists)
// there. QueryExecModeCacheDescribe avoids named statements while still
// letting pgx learn parameter types, so it works both with a direct
// connection and through a pooler.
func Open(ctx context.Context, url string, opts ...Option) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("meta: parse database url: %w", err)
	}
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeCacheDescribe
	cfg.MaxConns = 10
	for _, o := range opts {
		o(cfg)
	}

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("meta: connect: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("meta: ping: %w", err)
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close() { s.pool.Close() }

// mapErr translates Postgres errors into this package's sentinel errors,
// keeping the original as context for logs.
func mapErr(op string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("meta: %s: %w", op, ErrNotFound)
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "23505": // unique_violation
			return fmt.Errorf("meta: %s: %w", op, ErrConflict)
		case "23503": // foreign_key_violation: a referenced row does not exist
			return fmt.Errorf("meta: %s: %w", op, ErrNotFound)
		case "23514", "22P02", "22001": // check_violation, invalid_text_representation (bad uuid), string too long
			return fmt.Errorf("meta: %s: %w", op, ErrInvalid)
		}
	}
	return fmt.Errorf("meta: %s: %w", op, err)
}

// ---- types -----------------------------------------------------------------

type User struct {
	ID          string // UUID
	Email       string
	DisplayName string
	CreatedAt   time.Time
}

type Document struct {
	ID             string
	OwnerID        string
	Title          string
	Settings       map[string]any
	LinkAccess     Access // what any signed-in user may do via the link: none, read or write
	CreatedAt      time.Time
	UpdatedAt      time.Time
	ContentSavedAt *time.Time // nil until the first successful flush
}

// Level is what a collaborator may do.
type Level string

const (
	LevelRead  Level = "read"
	LevelWrite Level = "write"
)

func (l Level) valid() bool { return l == LevelRead || l == LevelWrite }

// Access is the effective access of one user to one document.
type Access string

const (
	AccessNone  Access = "none"
	AccessRead  Access = "read"
	AccessWrite Access = "write"
	AccessOwner Access = "owner"
)

func (a Access) CanRead() bool  { return a == AccessRead || a == AccessWrite || a == AccessOwner }
func (a Access) CanWrite() bool { return a == AccessWrite || a == AccessOwner }

// rank orders the levels: none < read < write < owner. An unknown value ranks
// as none, so garbage can never grant access.
func (a Access) rank() int {
	switch a {
	case AccessRead:
		return 1
	case AccessWrite:
		return 2
	case AccessOwner:
		return 3
	}
	return 0
}

// MaxAccess returns the more powerful of two accesses. A user's effective
// access is the best of what they hold as owner, collaborator, or via the link.
func MaxAccess(a, b Access) Access {
	if b.rank() > a.rank() {
		return b
	}
	if a.rank() == 0 {
		return AccessNone
	}
	return a
}

// validLink reports whether a is allowed as a document's link_access.
func (a Access) validLink() bool { return a == AccessNone || a == AccessRead || a == AccessWrite }

// CollaboratorDetail is a collaborator joined with their account, for the
// owner's sharing screen.
type CollaboratorDetail struct {
	UserID      string
	Email       string
	DisplayName string
	Level       Level
	AddedAt     time.Time
}

type Collaborator struct {
	UserID      string
	Level       Level
	Permissions map[string]any
	AddedAt     time.Time
}

// AccessibleDocument is a document plus the caller's access to it.
type AccessibleDocument struct {
	Document
	Access Access
}

// errNoRows is used by statements (DELETE) that succeed but match nothing,
// so they report ErrNotFound like the SELECT-based calls do.
var errNoRows = pgx.ErrNoRows
