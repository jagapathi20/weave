package auth

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

type harness struct {
	svc     *Service
	store   *MemoryStore
	tickets *MemoryTicketStore
	limits  *MemoryLimiter
	clock   *fakeClock
	logs    *logCapture
}

type logCapture struct {
	mu    sync.Mutex
	lines []string
}

func (l *logCapture) logf(f string, a ...any) {
	l.mu.Lock()
	l.lines = append(l.lines, fmt.Sprintf(f, a...))
	l.mu.Unlock()
}

func (l *logCapture) contains(s string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, x := range l.lines {
		if strings.Contains(x, s) {
			return true
		}
	}
	return false
}

func newHarness(t *testing.T, mutate ...func(*Config)) *harness {
	t.Helper()
	clock := &fakeClock{t: t0}
	h := &harness{store: NewMemoryStore(), clock: clock, logs: &logCapture{}}
	h.store.Now = clock.Now
	h.tickets = NewMemoryTicketStore(clock.Now)
	h.limits = NewMemoryLimiter(clock.Now)
	cfg := Config{Keys: []Key{mustKey(t, secretA)}, Hasher: testHasher(), Now: clock.Now, AllowGuest: true, Logf: h.logs.logf}
	for _, m := range mutate {
		m(&cfg)
	}
	svc, err := NewService(h.store, h.tickets, h.limits, cfg)
	if err != nil {
		t.Fatal(err)
	}
	h.svc = svc
	return h
}

var ctx = context.Background()

const goodPW = "correct horse battery"

func (h *harness) register(t *testing.T, email string) Tokens {
	t.Helper()
	tk, err := h.svc.Register(ctx, email, "Ada", goodPW, "10.0.0.1")
	if err != nil {
		t.Fatalf("register %s: %v", email, err)
	}
	return tk
}

// ---- registration ---------------------------------------------------------------

func TestRegisterThenTokensWork(t *testing.T) {
	h := newHarness(t)
	tk := h.register(t, "ada@example.com")
	id, err := h.svc.VerifyAccess(tk.AccessToken)
	if err != nil || id.UserID != tk.User.ID {
		t.Fatalf("access token: %+v %v", id, err)
	}
	if tk.User.Email != "ada@example.com" || tk.User.IsGuest || tk.ExpiresIn != 900 || tk.RefreshToken == "" {
		t.Fatalf("response = %+v", tk)
	}
	rec, _ := h.store.LoginRecordByEmail(ctx, "ADA@example.com")
	if !strings.HasPrefix(rec.PasswordHash, "$argon2id$") || strings.Contains(rec.PasswordHash, goodPW) {
		t.Fatalf("stored hash looks wrong: %q", rec.PasswordHash)
	}
}

func TestRegisterRejectsBadInput(t *testing.T) {
	h := newHarness(t)
	long := strings.Repeat("a", 250) + "@x.io"
	cases := []struct{ name, email, pw, display string }{
		{"no at", "ada.example.com", goodPW, ""},
		{"two ats", "a@b@example.com", goodPW, ""},
		{"at first", "@example.com", goodPW, ""},
		{"no dot in domain", "ada@localhost", goodPW, ""},
		{"trailing dot", "ada@example.", goodPW, ""},
		{"dot first in domain", "ada@.com", goodPW, ""},
		{"space", "a da@example.com", goodPW, ""},
		{"control char", "ada\x00@example.com", goodPW, ""},
		{"too long email", long, goodPW, ""},
		{"reserved domain", "x@guest.invalid", goodPW, ""},
		{"reserved domain, caps", "x@GUEST.INVALID", goodPW, ""},
		{"empty", "", goodPW, ""},
		{"short password", "ada@example.com", "short", ""},
		{"7 chars", "ada@example.com", "1234567", ""},
		{"password too long", "ada@example.com", strings.Repeat("p", 129), ""},
		{"name too long", "ada@example.com", goodPW, strings.Repeat("n", 101)},
	}
	for _, c := range cases {
		_, err := h.svc.Register(ctx, c.email, c.display, c.pw, "10.0.0.1")
		if !errors.Is(err, ErrInvalidInput) {
			t.Errorf("%s: err = %v, want ErrInvalidInput", c.name, err)
		}
	}
	// 8 multibyte characters are fine: the minimum counts characters, not bytes.
	if _, err := h.svc.Register(ctx, "ok@example.com", "", "日本語日本語日本", "10.0.0.1"); err != nil {
		t.Fatalf("8 CJK characters rejected: %v", err)
	}
}

func TestRegisterDuplicateEmailIgnoringCase(t *testing.T) {
	h := newHarness(t)
	h.register(t, "Ada@Example.com")
	for _, e := range []string{"Ada@Example.com", "ada@example.com", " ADA@EXAMPLE.COM "} {
		if _, err := h.svc.Register(ctx, e, "", goodPW, "10.0.0.1"); !errors.Is(err, ErrEmailTaken) {
			t.Errorf("%q: err = %v, want ErrEmailTaken", e, err)
		}
	}
}

func TestRegistrationIsRateLimitedPerIP(t *testing.T) {
	h := newHarness(t)
	for i := 0; i < registerIPLimit; i++ {
		if _, err := h.svc.Register(ctx, fmt.Sprintf("u%d@example.com", i), "", goodPW, "9.9.9.9"); err != nil {
			t.Fatalf("registration %d: %v", i, err)
		}
	}
	_, err := h.svc.Register(ctx, "late@example.com", "", goodPW, "9.9.9.9")
	var rl *RateLimitedError
	if !errors.As(err, &rl) || rl.RetryAfter <= 0 {
		t.Fatalf("err = %v, want RateLimitedError with a wait", err)
	}
	if _, err := h.svc.Register(ctx, "late@example.com", "", goodPW, "8.8.8.8"); err != nil {
		t.Fatalf("a different address must be unaffected: %v", err)
	}
	h.clock.Advance(registerWindow + time.Second)
	if _, err := h.svc.Register(ctx, "later@example.com", "", goodPW, "9.9.9.9"); err != nil {
		t.Fatalf("after the window: %v", err)
	}
}

// ---- login ---------------------------------------------------------------------------

func TestLoginSucceedsAndIsCaseInsensitive(t *testing.T) {
	h := newHarness(t)
	reg := h.register(t, "ada@example.com")
	tk, err := h.svc.Login(ctx, " ADA@Example.com ", goodPW, "1.1.1.1")
	if err != nil {
		t.Fatal(err)
	}
	if tk.User.ID != reg.User.ID || tk.RefreshToken == reg.RefreshToken {
		t.Fatalf("login must return the same user with a NEW refresh token: %+v", tk)
	}
}

func TestLoginFailuresAreIndistinguishable(t *testing.T) {
	h := newHarness(t)
	h.register(t, "ada@example.com")
	g, _ := h.svc.Guest(ctx, "5.5.5.5")
	_, e1 := h.svc.Login(ctx, "ada@example.com", "wrong-password!", "1.1.1.1")
	_, e2 := h.svc.Login(ctx, "nobody@example.com", "wrong-password!", "1.1.1.2")
	_, e3 := h.svc.Login(ctx, g.User.Email, "anything-at-all", "1.1.1.3") // a guest has no password
	_, e4 := h.svc.Login(ctx, "", "", "1.1.1.4")
	for i, err := range []error{e1, e2, e3, e4} {
		if err != ErrInvalidCredentials {
			t.Errorf("case %d: err = %v, want exactly ErrInvalidCredentials", i, err)
		}
	}
}

// "No such user" must still do the expensive hash, or response time would
// reveal which emails are registered. Observable through the hasher's semaphore:
// with every slot taken, an unknown email must block exactly like a known one.
func TestUnknownEmailStillHashes(t *testing.T) {
	hasher := NewHasherWithParams(8, 1, 1, 1)
	h := newHarness(t, func(c *Config) { c.Hasher = hasher })
	h.register(t, "ada@example.com")
	hasher.sem <- struct{}{} // saturate
	defer func() { <-hasher.sem }()
	for _, email := range []string{"ada@example.com", "nobody@example.com"} {
		c, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
		_, err := h.svc.Login(c, email, "whatever-pw", "1.1.1.1")
		cancel()
		if err != ErrBusy {
			t.Errorf("%s: err = %v, want ErrBusy (the hash must be attempted for unknown users too)", email, err)
		}
	}
}

func TestLoginRateLimits(t *testing.T) {
	t.Run("pair limit blocks even the right password, but only for that address", func(t *testing.T) {
		h := newHarness(t)
		h.register(t, "ada@example.com")
		for i := 0; i < loginPairLimit; i++ {
			if _, err := h.svc.Login(ctx, "ada@example.com", "wrong-password", "6.6.6.6"); err != ErrInvalidCredentials {
				t.Fatalf("attempt %d: %v", i, err)
			}
		}
		_, err := h.svc.Login(ctx, "ada@example.com", goodPW, "6.6.6.6")
		var rl *RateLimitedError
		if !errors.As(err, &rl) || rl.RetryAfter <= 0 || rl.RetryAfter > loginWindow {
			t.Fatalf("attacker's address: %v, want RateLimitedError within the window", err)
		}
		// The victim, from somewhere else, is NOT locked out.
		if _, err := h.svc.Login(ctx, "ada@example.com", goodPW, "7.7.7.7"); err != nil {
			t.Fatalf("victim from another address: %v", err)
		}
		// The window ends, the attacker may try again.
		h.clock.Advance(loginWindow + time.Second)
		if _, err := h.svc.Login(ctx, "ada@example.com", goodPW, "6.6.6.6"); err != nil {
			t.Fatalf("after the window: %v", err)
		}
	})

	t.Run("a success resets the pair counter", func(t *testing.T) {
		h := newHarness(t)
		h.register(t, "ada@example.com")
		for round := 0; round < 3; round++ {
			for i := 0; i < loginPairLimit-1; i++ {
				h.svc.Login(ctx, "ada@example.com", "wrong-password", "6.6.6.6")
			}
			if _, err := h.svc.Login(ctx, "ada@example.com", goodPW, "6.6.6.6"); err != nil {
				t.Fatalf("round %d: %v", round, err)
			}
		}
	})

	t.Run("one address trying many accounts is stopped", func(t *testing.T) {
		h := newHarness(t)
		for i := 0; i < loginIPLimit; i++ {
			h.svc.Login(ctx, fmt.Sprintf("victim%d@example.com", i), "guess-guess", "6.6.6.6")
		}
		var rl *RateLimitedError
		_, err := h.svc.Login(ctx, "fresh-victim@example.com", "guess-guess", "6.6.6.6")
		if !errors.As(err, &rl) {
			t.Fatalf("err = %v, want RateLimitedError", err)
		}
	})

	t.Run("one account attacked from many addresses is stopped", func(t *testing.T) {
		h := newHarness(t)
		h.register(t, "ada@example.com")
		for i := 0; i < loginEmailLimit; i++ {
			h.svc.Login(ctx, "ada@example.com", "guess-guess", fmt.Sprintf("10.1.%d.%d", i/200, i%200))
		}
		var rl *RateLimitedError
		_, err := h.svc.Login(ctx, "ada@example.com", goodPW, "203.0.113.9")
		if !errors.As(err, &rl) {
			t.Fatalf("err = %v, want RateLimitedError", err)
		}
	})
}

type brokenLimiter struct{}

func (brokenLimiter) Count(context.Context, string) (int, time.Duration, error) {
	return 0, 0, errors.New("redis down")
}
func (brokenLimiter) Incr(context.Context, string, time.Duration) error {
	return errors.New("redis down")
}
func (brokenLimiter) Reset(context.Context, string) error { return errors.New("redis down") }

func TestRateLimiterOutageFailsOpen(t *testing.T) {
	h := newHarness(t)
	h.register(t, "ada@example.com")
	svc, _ := NewService(h.store, h.tickets, brokenLimiter{}, Config{Keys: []Key{mustKey(t, secretA)}, Hasher: testHasher(), Now: h.clock.Now, Logf: h.logs.logf})
	if _, err := svc.Login(ctx, "ada@example.com", goodPW, "1.1.1.1"); err != nil {
		t.Fatalf("login must keep working when the limiter is down: %v", err)
	}
}

// ---- refresh / logout ---------------------------------------------------------

func TestRefreshRotates(t *testing.T) {
	h := newHarness(t)
	tk := h.register(t, "ada@example.com")
	h.clock.Advance(time.Minute)
	n1, err := h.svc.Refresh(ctx, tk.RefreshToken)
	if err != nil {
		t.Fatal(err)
	}
	if n1.RefreshToken == tk.RefreshToken || n1.AccessToken == tk.AccessToken {
		t.Fatal("refresh must rotate BOTH tokens")
	}
	id, err := h.svc.VerifyAccess(n1.AccessToken)
	if err != nil || id.UserID != tk.User.ID {
		t.Fatalf("new access token: %+v %v", id, err)
	}
	if !id.ExpiresAt.After(mustID(t, h.svc, tk.AccessToken).ExpiresAt) {
		t.Fatal("the new access token must expire later than the old one")
	}
	n2, err := h.svc.Refresh(ctx, n1.RefreshToken) // the chain continues
	if err != nil {
		t.Fatalf("second rotation: %v", err)
	}
	if n2.RefreshToken == n1.RefreshToken {
		t.Fatal("not rotated")
	}
}

func mustID(t *testing.T, s *Service, tok string) Identity {
	t.Helper()
	id, err := s.VerifyAccess(tok)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestReusedRefreshTokenRevokesTheFamily(t *testing.T) {
	h := newHarness(t)
	tk := h.register(t, "ada@example.com")
	stolen := tk.RefreshToken
	legit, err := h.svc.Refresh(ctx, stolen) // the owner refreshes first
	if err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(DefaultReuseGrace + time.Second) // ... and later the thief replays the old token

	if _, err := h.svc.Refresh(ctx, stolen); err != ErrInvalidToken {
		t.Fatalf("replay: err = %v, want ErrInvalidToken", err)
	}
	if !h.logs.contains("reuse detected") {
		t.Error("reuse must be logged: it is the signal of a stolen token")
	}
	// The owner's newest token died with the family: that is the point.
	if _, err := h.svc.Refresh(ctx, legit.RefreshToken); err != ErrInvalidToken {
		t.Fatalf("newest token after family revocation: err = %v, want ErrInvalidToken", err)
	}
	// The owner can still log in again, and gets a fresh, working family.
	again, err := h.svc.Login(ctx, "ada@example.com", goodPW, "1.1.1.1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.svc.Refresh(ctx, again.RefreshToken); err != nil {
		t.Fatalf("fresh family after re-login: %v", err)
	}
}

func TestReplayWithinGraceIsARaceNotTheft(t *testing.T) {
	h := newHarness(t)
	tk := h.register(t, "ada@example.com")
	newest, err := h.svc.Refresh(ctx, tk.RefreshToken)
	if err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(DefaultReuseGrace / 2)
	if _, err := h.svc.Refresh(ctx, tk.RefreshToken); err != ErrRefreshRace {
		t.Fatalf("err = %v, want ErrRefreshRace", err)
	}
	if h.logs.contains("reuse detected") {
		t.Error("a race must not be reported as theft")
	}
	if _, err := h.svc.Refresh(ctx, newest.RefreshToken); err != nil {
		t.Fatalf("the family must survive a race: %v", err)
	}
}

func TestConcurrentRefreshExactlyOneWins(t *testing.T) {
	h := newHarness(t)
	tk := h.register(t, "ada@example.com")
	const n = 40
	var ok, race, other atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			switch _, err := h.svc.Refresh(ctx, tk.RefreshToken); {
			case err == nil:
				ok.Add(1)
			case err == ErrRefreshRace:
				race.Add(1)
			default:
				other.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if ok.Load() != 1 || race.Load() != n-1 || other.Load() != 0 {
		t.Fatalf("ok=%d race=%d other=%d, want 1/%d/0", ok.Load(), race.Load(), other.Load(), n-1)
	}
}

func TestRefreshTokenExpiryAndGarbage(t *testing.T) {
	h := newHarness(t)
	tk := h.register(t, "ada@example.com")
	for _, bad := range []string{"", "nope", strings.Repeat("x", 300), tk.AccessToken} {
		if _, err := h.svc.Refresh(ctx, bad); err != ErrInvalidToken {
			t.Errorf("Refresh(%.20q) = %v, want ErrInvalidToken", bad, err)
		}
	}
	h.clock.Advance(DefaultRefreshTTL + time.Second)
	if _, err := h.svc.Refresh(ctx, tk.RefreshToken); err != ErrInvalidToken {
		t.Fatalf("expired refresh token: %v", err)
	}
}

func TestLogoutRevokesAndIsIdempotent(t *testing.T) {
	h := newHarness(t)
	tk := h.register(t, "ada@example.com")
	next, _ := h.svc.Refresh(ctx, tk.RefreshToken)
	if err := h.svc.Logout(ctx, next.RefreshToken); err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(DefaultReuseGrace + time.Second)
	for _, rt := range []string{next.RefreshToken, tk.RefreshToken} { // the whole family, old links included
		if _, err := h.svc.Refresh(ctx, rt); err != ErrInvalidToken {
			t.Errorf("after logout: %v", err)
		}
	}
	for _, rt := range []string{next.RefreshToken, "never-existed", "", strings.Repeat("z", 999)} {
		if err := h.svc.Logout(ctx, rt); err != nil {
			t.Errorf("Logout(%.10q) = %v, want nil", rt, err)
		}
	}
	// Documented limit: the access token outlives logout until it expires.
	if _, err := h.svc.VerifyAccess(next.AccessToken); err != nil {
		t.Fatalf("access tokens are stateless and stay valid until expiry: %v", err)
	}
}

func TestLogoutOnlyAffectsOneFamily(t *testing.T) {
	h := newHarness(t)
	laptop := h.register(t, "ada@example.com")
	phone, _ := h.svc.Login(ctx, "ada@example.com", goodPW, "1.1.1.1")
	h.svc.Logout(ctx, laptop.RefreshToken)
	if _, err := h.svc.Refresh(ctx, phone.RefreshToken); err != nil {
		t.Fatalf("logging out on the laptop must not log out the phone: %v", err)
	}
}

// ---- guests, cleanup ---------------------------------------------------------------

func TestGuestDisabledByDefault(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.AllowGuest = false })
	if _, err := h.svc.Guest(ctx, "1.1.1.1"); err != ErrGuestsDisabled {
		t.Fatalf("err = %v, want ErrGuestsDisabled", err)
	}
}

func TestGuestFlow(t *testing.T) {
	h := newHarness(t)
	tk, err := h.svc.Guest(ctx, "1.1.1.1")
	if err != nil {
		t.Fatal(err)
	}
	if !tk.User.IsGuest || !strings.HasSuffix(tk.User.Email, "@"+guestEmailDomain) || !strings.HasPrefix(tk.User.DisplayName, "Guest ") {
		t.Fatalf("guest = %+v", tk.User)
	}
	if _, err := h.svc.Refresh(ctx, tk.RefreshToken); err != nil {
		t.Fatalf("guests can refresh: %v", err)
	}
	me, err := h.svc.Me(ctx, mustID(t, h.svc, tk.AccessToken))
	if err != nil || !me.IsGuest {
		t.Fatalf("Me = %+v %v", me, err)
	}
	// every guest is a distinct user
	other, _ := h.svc.Guest(ctx, "1.1.1.1")
	if other.User.ID == tk.User.ID || other.User.Email == tk.User.Email {
		t.Fatal("two guests share an identity")
	}
}

func TestGuestCreationIsRateLimited(t *testing.T) {
	h := newHarness(t)
	for i := 0; i < guestIPLimit; i++ {
		if _, err := h.svc.Guest(ctx, "4.4.4.4"); err != nil {
			t.Fatal(err)
		}
	}
	var rl *RateLimitedError
	if _, err := h.svc.Guest(ctx, "4.4.4.4"); !errors.As(err, &rl) {
		t.Fatalf("err = %v, want RateLimitedError", err)
	}
	if _, err := h.svc.Guest(ctx, "4.4.4.5"); err != nil {
		t.Fatalf("other address: %v", err)
	}
}

func TestPurgeRemovesOldGuestsAndExpiredTokens(t *testing.T) {
	h := newHarness(t)
	h.register(t, "ada@example.com")
	oldGuest, _ := h.svc.Guest(ctx, "1.1.1.1")
	keptGuest, _ := h.svc.Guest(ctx, "1.1.1.2")
	h.store.OwnsDocuments[keptGuest.User.ID] = true // owns a document: must be kept

	h.clock.Advance(DefaultGuestTTL + time.Hour)
	freshGuest, _ := h.svc.Guest(ctx, "1.1.1.3") // created AFTER the cutoff: must be kept

	tokens, guests, err := h.svc.Purge(ctx)
	if err != nil || guests != 1 || tokens != 0 {
		t.Fatalf("Purge = tokens %d guests %d err %v, want 0/1", tokens, guests, err)
	}
	if _, err := h.svc.Refresh(ctx, oldGuest.RefreshToken); err != ErrInvalidToken {
		t.Fatalf("deleted guest's refresh token still works: %v", err)
	}
	if _, err := h.svc.Me(ctx, Identity{UserID: oldGuest.User.ID}); err != ErrInvalidToken {
		t.Fatalf("purged guest's account still exists: %v", err)
	}
	for name, tk := range map[string]Tokens{"owner-guest": keptGuest, "fresh guest": freshGuest} {
		if _, err := h.svc.Me(ctx, Identity{UserID: tk.User.ID}); err != nil {
			t.Errorf("%s was purged: %v", name, err)
		}
	}
	if _, err := h.svc.Login(ctx, "ada@example.com", goodPW, "2.2.2.2"); err != nil {
		t.Fatalf("real users are never purged: %v", err)
	}

	h.clock.Advance(DefaultRefreshTTL)
	if tokens, _, _ := h.svc.Purge(ctx); tokens == 0 {
		t.Fatal("expired refresh tokens were not purged")
	}
}

func TestMeForDeletedUser(t *testing.T) {
	h := newHarness(t)
	if _, err := h.svc.Me(ctx, Identity{UserID: "00000000-0000-4000-8000-00000000dead"}); err != ErrInvalidToken {
		t.Fatalf("err = %v, want ErrInvalidToken", err)
	}
}

// ---- tickets -------------------------------------------------------------------

func TestTicketIsSingleUse(t *testing.T) {
	h := newHarness(t)
	tk := h.register(t, "ada@example.com")
	id := mustID(t, h.svc, tk.AccessToken)
	ticket, err := h.svc.IssueTicket(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	got, err := h.svc.RedeemTicket(ctx, ticket)
	if err != nil || got.UserID != id.UserID || !got.ExpiresAt.Equal(id.ExpiresAt) {
		t.Fatalf("redeem = %+v %v; want %+v (ticket inherits the access token's expiry)", got, err, id)
	}
	if _, err := h.svc.RedeemTicket(ctx, ticket); err != ErrInvalidToken {
		t.Fatalf("second redeem: %v, want ErrInvalidToken", err)
	}
}

func TestTicketExpires(t *testing.T) {
	h := newHarness(t)
	id := mustID(t, h.svc, h.register(t, "ada@example.com").AccessToken)
	ticket, _ := h.svc.IssueTicket(ctx, id)
	h.clock.Advance(DefaultTicketTTL + time.Second)
	if _, err := h.svc.RedeemTicket(ctx, ticket); err != ErrInvalidToken {
		t.Fatalf("stale ticket: %v", err)
	}
}

// A ticket must not carry a connection beyond the access token it came from.
func TestTicketCannotOutliveItsAccessToken(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.AccessTTL = 10 * time.Second; c.TicketTTL = time.Minute })
	id := mustID(t, h.svc, h.register(t, "ada@example.com").AccessToken)
	ticket, _ := h.svc.IssueTicket(ctx, id)
	h.clock.Advance(15 * time.Second) // ticket is still fresh, the token is not
	if _, err := h.svc.RedeemTicket(ctx, ticket); err != ErrInvalidToken {
		t.Fatalf("err = %v, want ErrInvalidToken", err)
	}
}

func TestTicketGarbage(t *testing.T) {
	h := newHarness(t)
	for _, bad := range []string{"", "nope", strings.Repeat("a", 300)} {
		if _, err := h.svc.RedeemTicket(ctx, bad); err != ErrInvalidToken {
			t.Errorf("RedeemTicket(%.10q) = %v", bad, err)
		}
	}
}

func TestConcurrentRedeemExactlyOneWins(t *testing.T) {
	h := newHarness(t)
	id := mustID(t, h.svc, h.register(t, "ada@example.com").AccessToken)
	for round := 0; round < 20; round++ {
		ticket, _ := h.svc.IssueTicket(ctx, id)
		var wins atomic.Int32
		var wg sync.WaitGroup
		for i := 0; i < 30; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if _, err := h.svc.RedeemTicket(ctx, ticket); err == nil {
					wins.Add(1)
				}
			}()
		}
		wg.Wait()
		if wins.Load() != 1 {
			t.Fatalf("round %d: %d redemptions succeeded, want exactly 1", round, wins.Load())
		}
	}
}

func TestTicketMintingIsRateLimitedPerUser(t *testing.T) {
	h := newHarness(t)
	id := mustID(t, h.svc, h.register(t, "ada@example.com").AccessToken)
	for i := 0; i < ticketUserLimit; i++ {
		if _, err := h.svc.IssueTicket(ctx, id); err != nil {
			t.Fatalf("ticket %d: %v", i, err)
		}
	}
	var rl *RateLimitedError
	if _, err := h.svc.IssueTicket(ctx, id); !errors.As(err, &rl) {
		t.Fatalf("err = %v, want RateLimitedError", err)
	}
}

func TestNewServiceValidation(t *testing.T) {
	if _, err := NewService(NewMemoryStore(), NewMemoryTicketStore(nil), NewMemoryLimiter(nil), Config{}); err == nil {
		t.Fatal("a service with no signing key was created")
	}
}

// Every event the service reports must be one of EventNames: they become
// metric label values, and an unlisted one would be a series nobody zeroed
// (and a sign that names are being built dynamically).
func TestEventsAreFromTheFixedSet(t *testing.T) {
	known := map[string]bool{}
	for _, e := range EventNames {
		known[e] = true
	}
	var got []string
	h := newHarness(t, func(c *Config) { c.OnEvent = func(e string) { got = append(got, e) } })
	svc, ctx := h.svc, context.Background()

	tok, err := svc.Register(ctx, "events@example.com", "A", goodPW, "1.2.3.4")
	if err != nil {
		t.Fatal(err)
	}
	svc.Login(ctx, "events@example.com", "definitely-not-it", "1.2.3.4")
	svc.Login(ctx, "events@example.com", goodPW, "1.2.3.4")
	id, err := svc.VerifyAccess(tok.AccessToken)
	if err != nil {
		t.Fatal(err)
	}
	ticket, _ := svc.IssueTicket(ctx, id)
	svc.RedeemTicket(ctx, ticket)
	svc.RedeemTicket(ctx, ticket) // single use
	svc.Guest(ctx, "5.6.7.8")
	svc.Refresh(ctx, tok.RefreshToken)
	h.clock.Advance(DefaultReuseGrace + time.Second)
	svc.Refresh(ctx, tok.RefreshToken) // replaying an exchanged token: reuse
	svc.Refresh(ctx, "")

	want := []string{"register_ok", "login_failed", "login_ok", "ticket_issue_ok", "ticket_redeem_ok",
		"ticket_redeem_failed", "guest_ok", "refresh_ok", "refresh_reuse", "refresh_invalid"}
	seen := map[string]bool{}
	for _, e := range got {
		if !known[e] {
			t.Errorf("event %q is not in EventNames", e)
		}
		seen[e] = true
	}
	for _, w := range want {
		if !seen[w] {
			t.Errorf("expected event %q, got %v", w, got)
		}
	}
}
