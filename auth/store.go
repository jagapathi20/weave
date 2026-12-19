package auth

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/jagapathi20/weave/meta"
)

// Store is what auth needs from the database. *meta.Store implements it
// (Postgres); MemoryStore implements it for tests and for running without a
// database. Both must behave identically: store_contract_test.go runs the SAME
// scenarios against each.
type Store interface {
	CreateUserWithPassword(ctx context.Context, email, displayName, passwordHash string) (meta.User, error)
	CreateGuest(ctx context.Context, email, displayName string) (meta.User, error)
	LoginRecordByEmail(ctx context.Context, email string) (meta.LoginRecord, error)
	GetUser(ctx context.Context, id string) (meta.User, error)
	IsGuest(ctx context.Context, userID string) (bool, error)
	StartRefreshFamily(ctx context.Context, userID string, hash []byte, expires time.Time) error
	RotateRefreshToken(ctx context.Context, oldHash, newHash []byte, newExpires, now time.Time, grace time.Duration) (string, error)
	RevokeRefreshFamily(ctx context.Context, hash []byte, now time.Time) error
	PurgeExpired(ctx context.Context, now, guestCutoff time.Time) (tokens, guests int64, err error)
}

var _ Store = (*meta.Store)(nil)
var _ Store = (*MemoryStore)(nil)

type memUser struct {
	rec meta.LoginRecord
}

type memToken struct {
	userID, family string
	expires        time.Time
	used, revoked  *time.Time
}

// MemoryStore is an in-process Store. It is a faithful model of the Postgres
// one (same error results for the same inputs), used by ws tests and as the
// reference the contract tests compare Postgres against.
type MemoryStore struct {
	mu      sync.Mutex
	nextID  int
	users   map[string]*memUser // by id
	byEmail map[string]string   // lower(email) -> id
	tokens  map[[32]byte]*memToken
	// OwnsDocuments lets a test mark a user as owning a document, to check that
	// PurgeExpired keeps such guests (Postgres learns it from the documents table).
	OwnsDocuments map[string]bool
	// Now stamps CreatedAt (Postgres uses its own clock). Tests that drive a
	// fake clock set it, so guest-age rules can be exercised.
	Now func() time.Time
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		users:         map[string]*memUser{},
		byEmail:       map[string]string{},
		tokens:        map[[32]byte]*memToken{},
		OwnsDocuments: map[string]bool{},
		Now:           time.Now,
	}
}

func (m *MemoryStore) create(email, name, hash string, guest bool) (meta.User, error) {
	email = strings.TrimSpace(email)
	if n := len(email); n < 3 || n > 254 || strings.Index(email, "@") < 1 || len([]rune(strings.TrimSpace(name))) > 100 {
		return meta.User{}, fmt.Errorf("meta: create user: %w", meta.ErrInvalid)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := strings.ToLower(email)
	if _, taken := m.byEmail[key]; taken {
		return meta.User{}, fmt.Errorf("meta: create user: %w", meta.ErrConflict)
	}
	m.nextID++
	id := fmt.Sprintf("00000000-0000-4000-8000-%012d", m.nextID)
	u := meta.User{ID: id, Email: email, DisplayName: strings.TrimSpace(name), CreatedAt: m.Now()}
	m.users[id] = &memUser{rec: meta.LoginRecord{User: u, PasswordHash: hash, IsGuest: guest}}
	m.byEmail[key] = id
	return u, nil
}

func (m *MemoryStore) CreateUserWithPassword(_ context.Context, email, name, hash string) (meta.User, error) {
	return m.create(email, name, hash, false)
}

func (m *MemoryStore) CreateGuest(_ context.Context, email, name string) (meta.User, error) {
	return m.create(email, name, "", true)
}

func (m *MemoryStore) LoginRecordByEmail(_ context.Context, email string) (meta.LoginRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	id, ok := m.byEmail[strings.ToLower(strings.TrimSpace(email))]
	if !ok {
		return meta.LoginRecord{}, fmt.Errorf("meta: login record: %w", meta.ErrNotFound)
	}
	return m.users[id].rec, nil
}

func (m *MemoryStore) GetUser(_ context.Context, id string) (meta.User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.users[id]
	if !ok {
		return meta.User{}, fmt.Errorf("meta: get user: %w", meta.ErrNotFound)
	}
	return u.rec.User, nil
}

func (m *MemoryStore) IsGuest(_ context.Context, id string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.users[id]
	if !ok {
		return false, fmt.Errorf("meta: is guest: %w", meta.ErrNotFound)
	}
	return u.rec.IsGuest, nil
}

func key32(h []byte) [32]byte {
	var k [32]byte
	copy(k[:], h)
	return k
}

func (m *MemoryStore) StartRefreshFamily(_ context.Context, userID string, hash []byte, expires time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.users[userID]; !ok {
		return fmt.Errorf("meta: start refresh family: %w", meta.ErrNotFound)
	}
	m.nextID++
	m.tokens[key32(hash)] = &memToken{userID: userID, family: fmt.Sprintf("fam-%d", m.nextID), expires: expires}
	return nil
}

func (m *MemoryStore) RotateRefreshToken(_ context.Context, oldHash, newHash []byte, newExpires, now time.Time, grace time.Duration) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	old, ok := m.tokens[key32(oldHash)]
	switch {
	case !ok, old.revoked != nil, !old.expires.After(now):
		return "", meta.ErrTokenInvalid
	case old.used != nil && now.Sub(*old.used) <= grace:
		return "", meta.ErrTokenRace
	case old.used != nil:
		for _, t := range m.tokens {
			if t.family == old.family && t.revoked == nil {
				n := now
				t.revoked = &n
			}
		}
		return "", meta.ErrTokenReused
	}
	n := now
	old.used = &n
	m.tokens[key32(newHash)] = &memToken{userID: old.userID, family: old.family, expires: newExpires}
	return old.userID, nil
}

func (m *MemoryStore) RevokeRefreshFamily(_ context.Context, hash []byte, now time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.tokens[key32(hash)]
	if !ok {
		return nil
	}
	for _, o := range m.tokens {
		if o.family == t.family && o.revoked == nil {
			n := now
			o.revoked = &n
		}
	}
	return nil
}

func (m *MemoryStore) PurgeExpired(_ context.Context, now, guestCutoff time.Time) (int64, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var tokens, guests int64
	for k, t := range m.tokens {
		if t.expires.Before(now) {
			delete(m.tokens, k)
			tokens++
		}
	}
	for id, u := range m.users {
		if u.rec.IsGuest && u.rec.User.CreatedAt.Before(guestCutoff) && !m.OwnsDocuments[id] {
			delete(m.users, id)
			delete(m.byEmail, strings.ToLower(u.rec.User.Email))
			for k, t := range m.tokens { // ON DELETE CASCADE
				if t.userID == id {
					delete(m.tokens, k)
				}
			}
			guests++
		}
	}
	return tokens, guests, nil
}
