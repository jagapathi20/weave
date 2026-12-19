package meta

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

var ctx = context.Background()

// Users that existed BEFORE authentication (created by Stage 6 code, with no
// password column) must survive migration 0002 and simply be unable to log in.
func TestMigration0002UpgradesExistingData(t *testing.T) {
	s := bareStore(t)
	migs, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	if len(migs) < 2 || migs[1].version != 2 {
		t.Fatalf("migrations = %+v", migs)
	}
	if err := s.migrate(ctx, migs[:1]); err != nil { // the schema as Stage 6 left it
		t.Fatal(err)
	}
	old := mustUser(t, s, "old@example.com")
	// Raw SQL on purpose: CreateDocument now selects columns (link_access) that
	// do not exist at this schema version, and a fixture for LEGACY data must
	// not depend on code written for the new schema.
	if _, err := s.pool.Exec(ctx, `INSERT INTO documents (id, owner_id, title) VALUES ('old-doc', $1::uuid, 'legacy')`, old.ID); err != nil {
		t.Fatal(err)
	}

	if err := s.migrate(ctx, migs); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	rec, err := s.LoginRecordByEmail(ctx, "OLD@example.com")
	if err != nil {
		t.Fatal(err)
	}
	if rec.User.ID != old.ID || rec.PasswordHash != "" || rec.IsGuest {
		t.Fatalf("pre-auth user after upgrade = %+v, want same id, no password, not a guest", rec)
	}
	doc, err := s.GetDocument(ctx, "old-doc")
	if err != nil {
		t.Fatalf("existing documents must be untouched: %v", err)
	}
	if doc.LinkAccess != AccessNone || doc.Title != "legacy" {
		t.Fatalf("legacy document after upgrade = %+v, want link_access none (migration 0003 must default to private)", doc)
	}
}

func TestGuestCannotHaveAPasswordInTheDatabase(t *testing.T) {
	s := testStore(t)
	_, err := s.pool.Exec(ctx, `INSERT INTO users (email, is_guest, password_hash) VALUES ('g@guest.invalid', true, '$argon2id$x')`)
	if err == nil {
		t.Fatal("the database accepted a guest with a password hash")
	}
	if mapped := mapErr("insert", err); !errors.Is(mapped, ErrInvalid) {
		t.Fatalf("mapped to %v, want ErrInvalid (check_violation)", mapped)
	}
}

func TestRefreshTokenSchemaConstraints(t *testing.T) {
	s := testStore(t)
	u := mustUser(t, s, "ada@example.com")
	exp := time.Now().Add(time.Hour)

	// only 32-byte hashes (SHA-256); a raw token could never be stored by mistake
	if err := s.StartRefreshFamily(ctx, u.ID, nil, exp); err == nil { // programmer error; NOT NULL rejects it (unmapped, unreachable via auth.Service)
		t.Error("a nil hash was stored")
	}
	for _, bad := range [][]byte{[]byte("short"), []byte(strings.Repeat("x", 64))} {
		if err := s.StartRefreshFamily(ctx, u.ID, bad, exp); !errors.Is(err, ErrInvalid) {
			t.Errorf("hash of %d bytes: err = %v, want ErrInvalid", len(bad), err)
		}
	}
	h := make([]byte, 32)
	h[0] = 1
	if err := s.StartRefreshFamily(ctx, u.ID, h, exp); err != nil {
		t.Fatal(err)
	}
	if err := s.StartRefreshFamily(ctx, u.ID, h, exp); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate hash: %v, want ErrConflict", err)
	}
	if err := s.StartRefreshFamily(ctx, "00000000-0000-4000-8000-0000000000ee", append([]byte{2}, make([]byte, 31)...), exp); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown user: %v, want ErrNotFound (foreign key)", err)
	}
}

// Deleting a user deletes their refresh tokens (ON DELETE CASCADE): nothing
// may outlive the account it authenticates.
func TestRefreshTokensCascadeWithUser(t *testing.T) {
	s := testStore(t)
	g, err := s.CreateGuest(ctx, "g@guest.invalid", "")
	if err != nil {
		t.Fatal(err)
	}
	h := make([]byte, 32)
	h[0] = 9
	s.StartRefreshFamily(ctx, g.ID, h, time.Now().Add(time.Hour))
	if n := countRows(t, s, "refresh_tokens"); n != 1 {
		t.Fatalf("tokens = %d", n)
	}
	if _, err := s.pool.Exec(ctx, `DELETE FROM users WHERE id = $1::uuid`, g.ID); err != nil {
		t.Fatal(err)
	}
	if n := countRows(t, s, "refresh_tokens"); n != 0 {
		t.Fatalf("%d refresh tokens survived their user", n)
	}
}

// The reuse revocation must be COMMITTED even though the call returns an error:
// a version that returned early and let the deferred Rollback run would
// silently keep the stolen family alive.
func TestReuseRevocationIsCommitted(t *testing.T) {
	s := testStore(t)
	u := mustUser(t, s, "ada@example.com")
	a, b := make([]byte, 32), make([]byte, 32)
	a[0], b[0] = 1, 2
	now := time.Now().UTC()
	exp := now.Add(time.Hour)
	s.StartRefreshFamily(ctx, u.ID, a, exp)
	if _, err := s.RotateRefreshToken(ctx, a, b, exp, now, time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RotateRefreshToken(ctx, a, make([]byte, 32), exp, now.Add(time.Minute), time.Second); !errors.Is(err, ErrTokenReused) {
		t.Fatalf("replay: %v", err)
	}
	var revoked int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM refresh_tokens WHERE revoked_at IS NOT NULL`).Scan(&revoked); err != nil || revoked != 2 {
		t.Fatalf("revoked rows = %d (%v), want both tokens of the family", revoked, err)
	}
}
