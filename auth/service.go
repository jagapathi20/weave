package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/jagapathi20/weave/meta"
)

// Defaults. The access token is short because it is sent with every request
// and so is the credential most likely to leak; the refresh token is long
// because it is sent rarely, but it is tracked server-side so it can be revoked.
const (
	DefaultAccessTTL  = 15 * time.Minute
	DefaultRefreshTTL = 7 * 24 * time.Hour
	DefaultReuseGrace = 5 * time.Second
	DefaultTicketTTL  = 30 * time.Second
	DefaultGuestTTL   = 24 * time.Hour

	guestEmailDomain = "guest.invalid" // ".invalid" is reserved: can never be a real mailbox

	minPasswordRunes = 8
	maxPasswordBytes = 128 // bounds hashing cost an attacker can request
	maxEmailLen      = 254
	maxNameRunes     = 100
	maxRefreshLen    = 256
)

// Limits (events per window). See Login for why there are three login keys.
const (
	loginWindow     = 15 * time.Minute
	loginPairLimit  = 5   // same email from the same address
	loginIPLimit    = 30  // any email from one address
	loginEmailLimit = 100 // one email from anywhere (distributed guessing)
	registerWindow  = time.Hour
	registerIPLimit = 10
	guestWindow     = time.Hour
	guestIPLimit    = 10
	ticketWindow    = time.Minute
	ticketUserLimit = 30
)

type Config struct {
	Keys       []Key // Keys[0] signs; all verify (rotation)
	AccessTTL  time.Duration
	RefreshTTL time.Duration
	ReuseGrace time.Duration
	TicketTTL  time.Duration
	GuestTTL   time.Duration
	AllowGuest bool
	Hasher     *Hasher
	Now        func() time.Time // tests inject a fake clock
	Logf       func(format string, args ...any)
	OnEvent    func(event string) // one of EventNames per operation (metrics); nil: ignored
}

type Service struct {
	store   Store
	tickets TicketStore
	limits  Limiter
	cfg     Config
	keys    keyring
	// dummyHash is verified against when the email is unknown, so "no such
	// user" costs the same time as "wrong password" and timing does not reveal
	// which emails are registered.
	dummyHash string
}

func NewService(store Store, tickets TicketStore, limits Limiter, cfg Config) (*Service, error) {
	if len(cfg.Keys) == 0 {
		return nil, errors.New("auth: at least one signing key is required")
	}
	if cfg.AccessTTL <= 0 {
		cfg.AccessTTL = DefaultAccessTTL
	}
	if cfg.RefreshTTL <= 0 {
		cfg.RefreshTTL = DefaultRefreshTTL
	}
	if cfg.ReuseGrace <= 0 {
		cfg.ReuseGrace = DefaultReuseGrace
	}
	if cfg.TicketTTL <= 0 {
		cfg.TicketTTL = DefaultTicketTTL
	}
	if cfg.GuestTTL <= 0 {
		cfg.GuestTTL = DefaultGuestTTL
	}
	if cfg.Hasher == nil {
		cfg.Hasher = NewHasher(0)
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logf == nil {
		cfg.Logf = log.Printf
	}
	if cfg.OnEvent == nil {
		cfg.OnEvent = func(string) {}
	}
	dummy, err := cfg.Hasher.Hash(context.Background(), "weave-dummy-password")
	if err != nil {
		return nil, err
	}
	return &Service{store: store, tickets: tickets, limits: limits, cfg: cfg, keys: keyring{keys: cfg.Keys}, dummyHash: dummy}, nil
}

// ---- response types ---------------------------------------------------------

type UserInfo struct {
	ID          string `json:"id"`
	Email       string `json:"email"`
	DisplayName string `json:"displayName"`
	IsGuest     bool   `json:"isGuest"`
}

// Tokens is what login, register, guest and refresh return.
type Tokens struct {
	AccessToken  string    `json:"accessToken"`
	RefreshToken string    `json:"refreshToken"`
	ExpiresIn    int       `json:"expiresIn"` // access token lifetime, seconds
	User         *UserInfo `json:"user,omitempty"`
}

// ---- registration, login, guest ---------------------------------------------

// Register creates an account and logs it in.
func (s *Service) Register(ctx context.Context, email, displayName, password, ip string) (Tokens, error) {
	v, err := s.register(ctx, email, displayName, password, ip)
	s.emit(eventFor("register", err))
	return v, err
}

func (s *Service) register(ctx context.Context, email, displayName, password, ip string) (Tokens, error) {
	email = strings.TrimSpace(email)
	displayName = strings.TrimSpace(displayName)
	if err := validateEmail(email); err != nil {
		return Tokens{}, err
	}
	if err := validatePassword(password); err != nil {
		return Tokens{}, err
	}
	if utf8.RuneCountInString(displayName) > maxNameRunes {
		return Tokens{}, invalid("display name must be at most %d characters", maxNameRunes)
	}
	rk := limitKey("register:ip", ip)
	if err := s.blocked(ctx, rule{rk, registerIPLimit}); err != nil {
		return Tokens{}, err
	}
	s.record(ctx, registerWindow, rk) // counts attempts, not successes: it is a spam limit

	hash, err := s.cfg.Hasher.Hash(ctx, password)
	if err != nil {
		return Tokens{}, err
	}
	u, err := s.store.CreateUserWithPassword(ctx, email, displayName, hash)
	switch {
	case errors.Is(err, meta.ErrConflict):
		return Tokens{}, ErrEmailTaken
	case errors.Is(err, meta.ErrInvalid):
		return Tokens{}, invalid("email or name rejected")
	case err != nil:
		return Tokens{}, err
	}
	return s.issue(ctx, u, false)
}

// Login checks a password and issues tokens.
//
// THREE failure counters, because one key cannot do both jobs:
//   - (email, ip) pair, 5 per 15 min: stops guessing one account from one
//     machine. Keyed by the pair, so an attacker typing a victim's email
//     repeatedly locks out only THEMSELVES, not the victim logging in from home.
//   - ip alone, 30 per 15 min: stops one machine trying many accounts.
//   - email alone, 100 per 15 min: stops a botnet spreading guesses over many
//     addresses. The limit is high on purpose: this is the one counter an
//     attacker could use to lock a victim out, so it must be hard to reach.
func (s *Service) Login(ctx context.Context, email, password, ip string) (Tokens, error) {
	v, err := s.login(ctx, email, password, ip)
	s.emit(eventFor("login", err))
	return v, err
}

func (s *Service) login(ctx context.Context, email, password, ip string) (Tokens, error) {
	email = strings.TrimSpace(email)
	if email == "" || len(email) > maxEmailLen || password == "" || len(password) > maxPasswordBytes {
		return Tokens{}, ErrInvalidCredentials
	}
	lower := strings.ToLower(email)
	pair, byIP, byEmail := limitKey("login:pair", lower+"|"+ip), limitKey("login:ip", ip), limitKey("login:email", lower)
	if err := s.blocked(ctx, rule{pair, loginPairLimit}, rule{byIP, loginIPLimit}, rule{byEmail, loginEmailLimit}); err != nil {
		return Tokens{}, err
	}

	rec, err := s.store.LoginRecordByEmail(ctx, email)
	hash, known := rec.PasswordHash, err == nil && rec.PasswordHash != ""
	if err != nil && !errors.Is(err, meta.ErrNotFound) {
		return Tokens{}, err
	}
	if !known {
		hash = s.dummyHash // burn the same time as a real check (see dummyHash)
	}
	ok, verr := s.cfg.Hasher.Verify(ctx, password, hash)
	if errors.Is(verr, ErrBusy) {
		return Tokens{}, ErrBusy
	}
	if verr != nil {
		s.cfg.Logf("auth: stored password hash for a user is unreadable: %v", verr)
	}
	if !ok || !known {
		s.record(ctx, loginWindow, pair, byIP, byEmail)
		return Tokens{}, ErrInvalidCredentials
	}
	if err := s.limits.Reset(ctx, pair); err != nil {
		s.cfg.Logf("auth: reset login counter: %v", err)
	}
	return s.issue(ctx, rec.User, rec.IsGuest)
}

// Guest creates a throw-away, password-less account (for visitors who just want
// to try the editor). Off unless Config.AllowGuest. The per-address limit is
// what stops someone filling the users table; PurgeExpired removes old guests.
func (s *Service) Guest(ctx context.Context, ip string) (Tokens, error) {
	v, err := s.guest(ctx, ip)
	s.emit(eventFor("guest", err))
	return v, err
}

func (s *Service) guest(ctx context.Context, ip string) (Tokens, error) {
	if !s.cfg.AllowGuest {
		return Tokens{}, ErrGuestsDisabled
	}
	gk := limitKey("guest:ip", ip)
	if err := s.blocked(ctx, rule{gk, guestIPLimit}); err != nil {
		return Tokens{}, err
	}
	s.record(ctx, guestWindow, gk)

	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return Tokens{}, err
	}
	tag := hex.EncodeToString(b[:])
	u, err := s.store.CreateGuest(ctx, "guest-"+tag+"@"+guestEmailDomain, "Guest "+tag[:4])
	if err != nil {
		return Tokens{}, err
	}
	return s.issue(ctx, u, true)
}

func (s *Service) issue(ctx context.Context, u meta.User, guest bool) (Tokens, error) {
	now := s.cfg.Now()
	access, _, err := s.keys.sign(u.ID, now, s.cfg.AccessTTL)
	if err != nil {
		return Tokens{}, err
	}
	refresh, err := randomToken()
	if err != nil {
		return Tokens{}, err
	}
	if err := s.store.StartRefreshFamily(ctx, u.ID, hashToken(refresh), now.Add(s.cfg.RefreshTTL)); err != nil {
		return Tokens{}, err
	}
	return Tokens{
		AccessToken: access, RefreshToken: refresh, ExpiresIn: int(s.cfg.AccessTTL.Seconds()),
		User: &UserInfo{ID: u.ID, Email: u.Email, DisplayName: u.DisplayName, IsGuest: guest},
	}, nil
}

// ---- refresh, logout ---------------------------------------------------------

// Refresh exchanges a refresh token for a new access token AND a new refresh
// token (rotation). The old refresh token stops working.
//
// If a token that was ALREADY exchanged is presented again, someone has a copy
// (a thief, or a client that lost its newest token). The whole family is
// revoked, which logs everyone out, thief and owner alike, and the owner simply
// logs in again. Exception: a replay within ReuseGrace is treated as a harmless
// race between two tabs and answered with ErrRefreshRace, revoking nothing.
func (s *Service) Refresh(ctx context.Context, refreshToken string) (Tokens, error) {
	if refreshToken == "" || len(refreshToken) > maxRefreshLen {
		s.emit("refresh_invalid")
		return Tokens{}, ErrInvalidToken
	}
	now := s.cfg.Now()
	next, err := randomToken()
	if err != nil {
		s.emit("refresh_failed")
		return Tokens{}, err
	}
	userID, err := s.store.RotateRefreshToken(ctx, hashToken(refreshToken), hashToken(next), now.Add(s.cfg.RefreshTTL), now, s.cfg.ReuseGrace)
	switch {
	case errors.Is(err, meta.ErrTokenInvalid):
		s.emit("refresh_invalid")
		return Tokens{}, ErrInvalidToken
	case errors.Is(err, meta.ErrTokenReused):
		s.emit("refresh_reuse") // a stolen token, or a client that lost its newest one
		s.cfg.Logf("auth: refresh token reuse detected; token family revoked")
		return Tokens{}, ErrInvalidToken
	case errors.Is(err, meta.ErrTokenRace):
		s.emit("refresh_race")
		return Tokens{}, ErrRefreshRace
	case err != nil:
		s.emit("refresh_failed")
		return Tokens{}, err
	}
	access, _, err := s.keys.sign(userID, now, s.cfg.AccessTTL)
	if err != nil {
		s.emit("refresh_failed")
		return Tokens{}, err
	}
	s.emit("refresh_ok")
	return Tokens{AccessToken: access, RefreshToken: next, ExpiresIn: int(s.cfg.AccessTTL.Seconds())}, nil
}

// Logout revokes the token's whole family. It always succeeds from the
// caller's view (unknown tokens included), so it cannot be used to probe tokens.
// Access tokens already issued stay valid until they expire (<= AccessTTL);
// that is the price of stateless access tokens.
func (s *Service) Logout(ctx context.Context, refreshToken string) error {
	if refreshToken == "" || len(refreshToken) > maxRefreshLen {
		return nil
	}
	return s.store.RevokeRefreshFamily(ctx, hashToken(refreshToken), s.cfg.Now())
}

// ---- verification, tickets ---------------------------------------------------

// VerifyAccess checks an access token (signature, algorithm, issuer, expiry).
// It is stateless: no database call, which is why it is cheap enough to run
// on every WebSocket upgrade and re-auth.
func (s *Service) VerifyAccess(token string) (Identity, error) {
	return s.keys.verify(token, s.cfg.Now())
}

// IssueTicket mints a single-use WebSocket ticket for an already-verified
// identity. The ticket inherits the access token's expiry, so a connection
// opened with it cannot outlive the token it came from.
func (s *Service) IssueTicket(ctx context.Context, id Identity) (string, error) {
	v, err := s.issueTicket(ctx, id)
	s.emit(eventFor("ticket_issue", err))
	return v, err
}

func (s *Service) issueTicket(ctx context.Context, id Identity) (string, error) {
	tk := limitKey("ticket:user", id.UserID)
	if err := s.blocked(ctx, rule{tk, ticketUserLimit}); err != nil {
		return "", err
	}
	s.record(ctx, ticketWindow, tk)
	t, err := randomToken()
	if err != nil {
		return "", err
	}
	if err := s.tickets.Put(ctx, t, id, s.cfg.TicketTTL); err != nil {
		return "", err
	}
	return t, nil
}

// RedeemTicket consumes a ticket. A store failure is returned as an error
// (the caller should answer 503), distinct from ErrInvalidToken (answer 401).
func (s *Service) RedeemTicket(ctx context.Context, ticket string) (Identity, error) {
	v, err := s.redeemTicket(ctx, ticket)
	s.emit(eventFor("ticket_redeem", err))
	return v, err
}

func (s *Service) redeemTicket(ctx context.Context, ticket string) (Identity, error) {
	if ticket == "" || len(ticket) > maxRefreshLen {
		return Identity{}, ErrInvalidToken
	}
	id, ok, err := s.tickets.Take(ctx, ticket)
	if err != nil {
		return Identity{}, err
	}
	if !ok || !id.ExpiresAt.After(s.cfg.Now()) {
		return Identity{}, ErrInvalidToken
	}
	return id, nil
}

// Me returns the account behind an identity.
func (s *Service) Me(ctx context.Context, id Identity) (UserInfo, error) {
	u, err := s.store.GetUser(ctx, id.UserID)
	if errors.Is(err, meta.ErrNotFound) {
		return UserInfo{}, ErrInvalidToken // account was deleted (e.g. an expired guest)
	}
	if err != nil {
		return UserInfo{}, err
	}
	g, err := s.store.IsGuest(ctx, id.UserID)
	if err != nil {
		return UserInfo{}, err
	}
	return UserInfo{ID: u.ID, Email: u.Email, DisplayName: u.DisplayName, IsGuest: g}, nil
}

// Purge deletes expired refresh tokens and expired guest accounts.
func (s *Service) Purge(ctx context.Context) (tokens, guests int64, err error) {
	now := s.cfg.Now()
	return s.store.PurgeExpired(ctx, now, now.Add(-s.cfg.GuestTTL))
}

// RunCleanup calls Purge every interval until ctx ends.
func (s *Service) RunCleanup(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			pctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			tk, g, err := s.Purge(pctx)
			cancel()
			if err != nil {
				s.cfg.Logf("auth: cleanup: %v", err)
			} else if tk+g > 0 {
				s.cfg.Logf("auth: cleanup removed %d expired refresh tokens and %d guest accounts", tk, g)
			}
		}
	}
}

// ---- rate-limit plumbing ------------------------------------------------------

type rule struct {
	key   string
	limit int
}

func limitKey(kind, value string) string {
	sum := sha256.Sum256([]byte(value))
	return "weave:rl:" + kind + ":" + hex.EncodeToString(sum[:16])
}

// blocked returns a RateLimitedError if any rule's counter is at its limit.
// If the limiter itself fails (Redis down) we FAIL OPEN and log: refusing every
// login because a counter store is unreachable would turn a Redis blip into a
// full outage, and argon2's cost already slows online guessing.
func (s *Service) blocked(ctx context.Context, rules ...rule) error {
	var worst time.Duration
	hit := false
	for _, r := range rules {
		n, ttl, err := s.limits.Count(ctx, r.key)
		if err != nil {
			s.cfg.Logf("auth: rate limiter unavailable, allowing request: %v", err)
			return nil
		}
		if n >= r.limit {
			hit = true
			if ttl > worst {
				worst = ttl
			}
		}
	}
	if hit {
		if worst <= 0 {
			worst = time.Second
		}
		return &RateLimitedError{RetryAfter: worst}
	}
	return nil
}

func (s *Service) record(ctx context.Context, window time.Duration, keys ...string) {
	for _, k := range keys {
		if err := s.limits.Incr(ctx, k, window); err != nil {
			s.cfg.Logf("auth: rate limiter unavailable, not counting: %v", err)
			return
		}
	}
}

// ---- validation --------------------------------------------------------------

func validateEmail(e string) error {
	at := strings.IndexByte(e, '@')
	switch {
	case len(e) < 3 || len(e) > maxEmailLen:
		return invalid("email must be 3-%d characters", maxEmailLen)
	case at < 1 || at != strings.LastIndexByte(e, '@'):
		return invalid("email must contain exactly one @, not at the start")
	case !strings.Contains(e[at+1:], ".") || strings.HasSuffix(e, ".") || strings.HasPrefix(e[at+1:], "."):
		return invalid("email domain looks wrong")
	case strings.IndexFunc(e, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0:
		return invalid("email contains spaces or control characters")
	case strings.EqualFold(e[at+1:], guestEmailDomain):
		return invalid("that email domain is reserved")
	}
	return nil
}

func validatePassword(p string) error {
	if len(p) > maxPasswordBytes {
		return invalid("password must be at most %d bytes", maxPasswordBytes)
	}
	if utf8.RuneCountInString(p) < minPasswordRunes {
		return invalid("password must be at least %d characters", minPasswordRunes)
	}
	if !utf8.ValidString(p) {
		return invalid("password must be valid UTF-8")
	}
	return nil
}
