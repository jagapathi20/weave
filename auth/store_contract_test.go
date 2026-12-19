package auth

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	mrand "math/rand"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jagapathi20/weave/meta"
)

// The same scenarios run against MemoryStore and against a real Postgres. If
// the two ever disagree, the in-memory model (which the ws tests trust) is lying.

type contractStore interface {
	Store
	ownDocument(t *testing.T, userID string)
}

type memContract struct{ *MemoryStore }

func (m memContract) ownDocument(_ *testing.T, userID string) { m.OwnsDocuments[userID] = true }

type pgContract struct{ *meta.Store }

func (p pgContract) ownDocument(t *testing.T, userID string) {
	t.Helper()
	if _, err := p.CreateDocument(ctx, "doc-"+randHex(6), userID, ""); err != nil {
		t.Fatal(err)
	}
}

func randHex(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return fmt.Sprintf("%x", b)
}

// pgStore is a migrated Postgres store in a throw-away schema (same approach
// as the meta tests). Skips without PG_TEST_URL.
func pgStore(t *testing.T) *meta.Store {
	t.Helper()
	url := os.Getenv("PG_TEST_URL")
	if url == "" {
		t.Skip("set PG_TEST_URL to run Postgres tests")
	}
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	schema := "t_auth_" + randHex(6)
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
	})
	s, err := meta.Open(ctx, url, meta.WithSchema(schema))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return s
}

func forEachStore(t *testing.T, fn func(t *testing.T, s contractStore)) {
	t.Run("memory", func(t *testing.T) { fn(t, memContract{NewMemoryStore()}) })
	t.Run("postgres", func(t *testing.T) { fn(t, pgContract{pgStore(t)}) })
}

func h32() []byte { b := make([]byte, 32); rand.Read(b); return b }

func mustCreate(t *testing.T, s Store, email string) meta.User {
	t.Helper()
	u, err := s.CreateUserWithPassword(ctx, email, "", "$argon2id$stub")
	if err != nil {
		t.Fatalf("create %s: %v", email, err)
	}
	return u
}

func TestContractUsers(t *testing.T) {
	forEachStore(t, func(t *testing.T, s contractStore) {
		u := mustCreate(t, s, "Ada@Example.com")
		if u.ID == "" || u.Email != "Ada@Example.com" {
			t.Fatalf("user = %+v", u)
		}
		for _, dup := range []string{"ada@example.com", " ADA@EXAMPLE.COM"} {
			if _, err := s.CreateUserWithPassword(ctx, dup, "", "h"); !errors.Is(err, meta.ErrConflict) {
				t.Errorf("duplicate %q: %v, want ErrConflict", dup, err)
			}
		}
		if _, err := s.CreateGuest(ctx, "ada@example.com", ""); !errors.Is(err, meta.ErrConflict) {
			t.Errorf("guest with a taken email: %v", err)
		}
		for _, bad := range []string{"", "ab", "noat", "@x.com"} {
			if _, err := s.CreateUserWithPassword(ctx, bad, "", "h"); !errors.Is(err, meta.ErrInvalid) {
				t.Errorf("email %q: %v, want ErrInvalid", bad, err)
			}
		}
		if _, err := s.CreateUserWithPassword(ctx, "n@x.com", string(make([]rune, 101)), "h"); err == nil {
			t.Error("a 101-character name was accepted")
		}

		rec, err := s.LoginRecordByEmail(ctx, "  aDa@example.COM ")
		if err != nil || rec.User.ID != u.ID || rec.PasswordHash != "$argon2id$stub" || rec.IsGuest {
			t.Fatalf("login record = %+v %v", rec, err)
		}
		if _, err := s.LoginRecordByEmail(ctx, "nobody@example.com"); !errors.Is(err, meta.ErrNotFound) {
			t.Errorf("unknown email: %v", err)
		}

		g, err := s.CreateGuest(ctx, "guest-1@guest.invalid", "Guest 1")
		if err != nil {
			t.Fatal(err)
		}
		grec, _ := s.LoginRecordByEmail(ctx, g.Email)
		if !grec.IsGuest || grec.PasswordHash != "" {
			t.Fatalf("guest record = %+v", grec)
		}
		if isG, err := s.IsGuest(ctx, g.ID); err != nil || !isG {
			t.Fatalf("IsGuest(guest) = %v %v", isG, err)
		}
		if isG, _ := s.IsGuest(ctx, u.ID); isG {
			t.Fatal("IsGuest(user) = true")
		}
		if got, err := s.GetUser(ctx, u.ID); err != nil || got.Email != u.Email {
			t.Fatalf("GetUser = %+v %v", got, err)
		}
		if _, err := s.GetUser(ctx, "00000000-0000-4000-8000-0000000000ff"); !errors.Is(err, meta.ErrNotFound) {
			t.Errorf("GetUser(unknown): %v", err)
		}
	})
}

const grace = 5 * time.Second

func TestContractRotation(t *testing.T) {
	forEachStore(t, func(t *testing.T, s contractStore) {
		u := mustCreate(t, s, "ada@example.com")
		a, b, c := h32(), h32(), h32()
		exp := t0.Add(7 * 24 * time.Hour)
		if err := s.StartRefreshFamily(ctx, u.ID, a, exp); err != nil {
			t.Fatal(err)
		}

		if _, err := s.RotateRefreshToken(ctx, h32(), h32(), exp, t0, grace); err != meta.ErrTokenInvalid {
			t.Fatalf("unknown token: %v", err)
		}
		uid, err := s.RotateRefreshToken(ctx, a, b, exp, t0, grace)
		if err != nil || uid != u.ID {
			t.Fatalf("first rotation = %q %v", uid, err)
		}
		// replay within grace: race, nothing revoked
		if _, err := s.RotateRefreshToken(ctx, a, c, exp, t0.Add(grace), grace); err != meta.ErrTokenRace {
			t.Fatalf("replay at exactly the grace boundary: %v, want ErrTokenRace", err)
		}
		if _, err := s.RotateRefreshToken(ctx, b, c, exp, t0.Add(time.Second), grace); err != nil {
			t.Fatalf("the family must survive a race: %v", err)
		}
		// replay after grace: theft. Family dies, INCLUDING the newest token.
		if _, err := s.RotateRefreshToken(ctx, a, h32(), exp, t0.Add(grace+time.Second), grace); err != meta.ErrTokenReused {
			t.Fatalf("late replay: %v, want ErrTokenReused", err)
		}
		if _, err := s.RotateRefreshToken(ctx, c, h32(), exp, t0.Add(grace+2*time.Second), grace); err != meta.ErrTokenInvalid {
			t.Fatalf("newest token after revocation: %v, want ErrTokenInvalid", err)
		}
		// and the revoked family stays dead, even for the replayed token
		if _, err := s.RotateRefreshToken(ctx, a, h32(), exp, t0.Add(time.Hour), grace); err != meta.ErrTokenInvalid {
			t.Fatalf("replay into a revoked family: %v", err)
		}
	})
}

func TestContractExpiredTokenIsInvalid(t *testing.T) {
	forEachStore(t, func(t *testing.T, s contractStore) {
		u := mustCreate(t, s, "ada@example.com")
		a := h32()
		s.StartRefreshFamily(ctx, u.ID, a, t0.Add(time.Hour))
		if _, err := s.RotateRefreshToken(ctx, a, h32(), t0.Add(2*time.Hour), t0.Add(time.Hour), grace); err != meta.ErrTokenInvalid {
			t.Fatalf("at the expiry instant: %v, want ErrTokenInvalid", err)
		}
	})
}

func TestContractConcurrentRotationExactlyOneWins(t *testing.T) {
	forEachStore(t, func(t *testing.T, s contractStore) {
		u := mustCreate(t, s, "ada@example.com")
		exp := t0.Add(24 * time.Hour)

		// Warm the connection pool first. With a cold pool the goroutines are
		// staggered by connection setup and the race window is too narrow to
		// hit: a version of this test with one token and a cold pool let a
		// missing row lock (FOR UPDATE) go unnoticed.
		var warm sync.WaitGroup
		for i := 0; i < 12; i++ {
			warm.Add(1)
			go func() { defer warm.Done(); s.GetUser(ctx, u.ID) }()
		}
		warm.Wait()

		const n, rounds = 20, 40
		for round := 0; round < rounds; round++ {
			a := h32()
			if err := s.StartRefreshFamily(ctx, u.ID, a, exp); err != nil {
				t.Fatal(err)
			}
			var ok, race, other atomic.Int32
			var wg sync.WaitGroup
			start := make(chan struct{})
			var mu sync.Mutex
			var winnerHash []byte
			for i := 0; i < n; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					next := h32()
					<-start
					switch _, err := s.RotateRefreshToken(ctx, a, next, exp, t0, grace); err {
					case nil:
						ok.Add(1)
						mu.Lock()
						winnerHash = next
						mu.Unlock()
					case meta.ErrTokenRace:
						race.Add(1)
					default:
						other.Add(1)
						t.Errorf("unexpected error: %v", err)
					}
				}()
			}
			close(start)
			wg.Wait()
			if ok.Load() != 1 || race.Load() != n-1 {
				t.Fatalf("round %d: ok=%d race=%d other=%d, want 1/%d/0", round, ok.Load(), race.Load(), other.Load(), n-1)
			}
			// exactly one NEW token exists: the winner's
			if _, err := s.RotateRefreshToken(ctx, winnerHash, h32(), exp, t0.Add(time.Second), grace); err != nil {
				t.Fatalf("round %d: the winner's token must work: %v", round, err)
			}
		}
	})
}

func TestContractRevokeFamily(t *testing.T) {
	forEachStore(t, func(t *testing.T, s contractStore) {
		u := mustCreate(t, s, "ada@example.com")
		exp := t0.Add(24 * time.Hour)
		a, b, other := h32(), h32(), h32()
		s.StartRefreshFamily(ctx, u.ID, a, exp)
		s.StartRefreshFamily(ctx, u.ID, other, exp) // a second login = a second family
		if _, err := s.RotateRefreshToken(ctx, a, b, exp, t0, grace); err != nil {
			t.Fatal(err)
		}
		if err := s.RevokeRefreshFamily(ctx, b, t0.Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		if _, err := s.RotateRefreshToken(ctx, b, h32(), exp, t0.Add(time.Minute), grace); err != meta.ErrTokenInvalid {
			t.Fatalf("revoked newest: %v", err)
		}
		if _, err := s.RotateRefreshToken(ctx, a, h32(), exp, t0.Add(time.Minute), grace); err != meta.ErrTokenInvalid {
			t.Fatalf("revoked older link: %v (revocation must cover the whole chain)", err)
		}
		if _, err := s.RotateRefreshToken(ctx, other, h32(), exp, t0.Add(time.Minute), grace); err != nil {
			t.Fatalf("the OTHER family must be untouched: %v", err)
		}
		if err := s.RevokeRefreshFamily(ctx, h32(), t0); err != nil {
			t.Fatalf("revoking an unknown token must be a no-op: %v", err)
		}
	})
}

func TestContractPurge(t *testing.T) {
	forEachStore(t, func(t *testing.T, s contractStore) {
		real := mustCreate(t, s, "real@example.com")
		oldGuest, _ := s.CreateGuest(ctx, "g1@guest.invalid", "")
		ownerGuest, _ := s.CreateGuest(ctx, "g2@guest.invalid", "")
		s.ownDocument(t, ownerGuest.ID)
		s.StartRefreshFamily(ctx, oldGuest.ID, h32(), t0.Add(24*time.Hour))
		expired, live := h32(), h32()
		s.StartRefreshFamily(ctx, real.ID, expired, t0.Add(time.Hour))
		s.StartRefreshFamily(ctx, real.ID, live, t0.Add(48*time.Hour))

		// cutoff in the past: nothing is old enough to purge as a guest
		tokens, guests, err := s.PurgeExpired(ctx, t0.Add(2*time.Hour), time.Now().Add(-time.Hour))
		if err != nil || tokens != 1 || guests != 0 {
			t.Fatalf("first purge = %d tokens %d guests %v, want 1/0", tokens, guests, err)
		}
		// cutoff in the future: both guests are old, but the one owning a document stays
		tokens, guests, err = s.PurgeExpired(ctx, t0.Add(2*time.Hour), time.Now().Add(time.Hour))
		if err != nil || guests != 1 || tokens != 0 {
			t.Fatalf("second purge = %d tokens %d guests %v, want 0/1", tokens, guests, err)
		}
		if _, err := s.GetUser(ctx, oldGuest.ID); !errors.Is(err, meta.ErrNotFound) {
			t.Errorf("old guest survived: %v", err)
		}
		for name, id := range map[string]string{"owner guest": ownerGuest.ID, "real user": real.ID} {
			if _, err := s.GetUser(ctx, id); err != nil {
				t.Errorf("%s was purged: %v", name, err)
			}
		}
		// the live token still rotates; the guest's token went with the guest (cascade)
		if _, err := s.RotateRefreshToken(ctx, live, h32(), t0.Add(72*time.Hour), t0.Add(2*time.Hour), grace); err != nil {
			t.Fatalf("live token: %v", err)
		}
	})
}

// ---- differential test --------------------------------------------------------------

type outcome struct {
	userIdx int // index into the users created, -1 if none
	err     string
}

func kind(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, meta.ErrTokenInvalid):
		return "invalid"
	case errors.Is(err, meta.ErrTokenReused):
		return "reused"
	case errors.Is(err, meta.ErrTokenRace):
		return "race"
	}
	return "other:" + err.Error()
}

// Random sequences of logins, rotations (valid, replayed, unknown), logouts,
// purges and time jumps, run against both stores in lock-step. Every single
// result must be identical.
func TestDifferentialMemoryVsPostgres(t *testing.T) {
	for seed := int64(1); seed <= 20; seed++ {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			mem := NewMemoryStore()
			pgs := pgContract{pgStore(t)} // a fresh schema per seed: both sides start empty
			rng := mrand.New(mrand.NewSource(seed))

			var memIDs, pgIDs []string
			for i := 0; i < 3; i++ {
				email := fmt.Sprintf("u%d-s%d-%s@example.com", i, seed, randHex(3))
				a, err1 := mem.CreateUserWithPassword(ctx, email, "", "h")
				b, err2 := pgs.CreateUserWithPassword(ctx, email, "", "h")
				if err1 != nil || err2 != nil {
					t.Fatal(err1, err2)
				}
				memIDs, pgIDs = append(memIDs, a.ID), append(pgIDs, b.ID)
			}
			idx := func(ids []string, id string) int {
				for i, v := range ids {
					if v == id {
						return i
					}
				}
				return -1
			}

			now := t0
			seen := map[string]int{} // outcome kinds reached, to prove the run exercises every branch
			defer func() { t.Logf("rotation outcomes: %v", seen) }()
			var pool [][]byte
			pick := func() []byte {
				if len(pool) == 0 || rng.Intn(6) == 0 {
					return h32() // unknown token
				}
				return pool[rng.Intn(len(pool))]
			}
			for step := 0; step < 400; step++ {
				switch op := rng.Intn(10); {
				case op == 0: // login
					u, h := rng.Intn(3), h32()
					exp := now.Add(time.Duration(1+rng.Intn(30)) * time.Minute)
					e1 := mem.StartRefreshFamily(ctx, memIDs[u], h, exp)
					e2 := pgs.StartRefreshFamily(ctx, pgIDs[u], h, exp)
					if (e1 == nil) != (e2 == nil) {
						t.Fatalf("seed %d step %d: start family: %v vs %v", seed, step, e1, e2)
					}
					pool = append(pool, h)
				case op <= 6: // rotate
					old, next := pick(), h32()
					exp := now.Add(time.Duration(1+rng.Intn(30)) * time.Minute)
					u1, e1 := mem.RotateRefreshToken(ctx, old, next, exp, now, grace)
					u2, e2 := pgs.RotateRefreshToken(ctx, old, next, exp, now, grace)
					o1, o2 := outcome{idx(memIDs, u1), kind(e1)}, outcome{idx(pgIDs, u2), kind(e2)}
					seen[o1.err]++
					if o1 != o2 {
						t.Fatalf("seed %d step %d (t=+%v): rotate: memory %+v, postgres %+v", seed, step, now.Sub(t0), o1, o2)
					}
					if e1 == nil {
						pool = append(pool, next)
					}
				case op == 7: // logout
					h := pick()
					e1, e2 := mem.RevokeRefreshFamily(ctx, h, now), pgs.RevokeRefreshFamily(ctx, h, now)
					if (e1 == nil) != (e2 == nil) {
						t.Fatalf("seed %d step %d: revoke: %v vs %v", seed, step, e1, e2)
					}
				case op == 8: // purge expired tokens (the guest cutoff is far in the past: no guests)
					t1, g1, _ := mem.PurgeExpired(ctx, now, time.Unix(0, 0))
					t2, g2, _ := pgs.PurgeExpired(ctx, now, time.Unix(0, 0))
					if t1 != t2 || g1 != g2 {
						t.Fatalf("seed %d step %d: purge: memory %d/%d, postgres %d/%d", seed, step, t1, g1, t2, g2)
					}
				default: // time passes: usually a little (around the grace boundary), sometimes a lot
					if rng.Intn(8) == 0 {
						now = now.Add(time.Duration(5+rng.Intn(40)) * time.Minute)
					} else {
						now = now.Add(time.Duration(rng.Intn(9)) * time.Second)
					}
				}
			}
		})
	}
}
