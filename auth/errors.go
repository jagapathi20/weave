// Package auth is Weave's authentication: password login, short-lived signed
// access tokens, server-tracked rotating refresh tokens, single-use WebSocket
// tickets, and the HTTP endpoints for all of it.
//
// It knows nothing about WebSockets or documents. The ws package depends on
// it (for Identity and two lookups), never the other way round.
package auth

import (
	"errors"
	"fmt"
	"time"
)

var (
	// ErrInvalidCredentials is deliberately the ONLY login failure: "no such
	// email" and "wrong password" must be indistinguishable to the caller.
	ErrInvalidCredentials = errors.New("auth: invalid email or password")

	// ErrInvalidToken covers every way an access token, refresh token or
	// ticket can be unusable (malformed, forged, expired, revoked, used).
	// Callers get no detail: detail helps an attacker, not a legitimate client.
	ErrInvalidToken = errors.New("auth: invalid or expired token")

	// ErrRefreshRace: the refresh token was exchanged a moment ago (two tabs
	// refreshing together). The client should retry with its newest token.
	ErrRefreshRace = errors.New("auth: refresh token was just exchanged, retry with the newest one")

	ErrEmailTaken     = errors.New("auth: email is already registered")
	ErrInvalidInput   = errors.New("auth: invalid input")
	ErrGuestsDisabled = errors.New("auth: guest access is disabled")

	// ErrBusy: too many password hashes are running at once; try again shortly.
	ErrBusy = errors.New("auth: server busy")
)

// RateLimitedError says how long to wait.
type RateLimitedError struct{ RetryAfter time.Duration }

func (e *RateLimitedError) Error() string {
	return fmt.Sprintf("auth: too many attempts, retry in %s", e.RetryAfter.Round(time.Second))
}

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidInput, fmt.Sprintf(format, args...))
}
