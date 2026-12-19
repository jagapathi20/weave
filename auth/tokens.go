package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const (
	issuer = "weave"
	// A real access token is ~200 bytes. Refusing anything bigger before
	// parsing bounds the work an unauthenticated caller can make us do.
	maxTokenLen = 2048
	minKeyLen   = 32
)

// Identity is who a verified token or ticket belongs to, and until when.
// ExpiresAt is the access token's expiry: a WebSocket connection opened with
// it must re-authenticate before that moment.
type Identity struct {
	UserID    string
	ExpiresAt time.Time
}

// Key is one HMAC signing secret. ID goes into the token's "kid" header so
// the verifier can tell which secret signed it (that is what makes rotation
// possible: new tokens use the new key while old ones still verify).
type Key struct {
	ID     string
	Secret []byte
}

// NewKey wraps a secret (at least 32 bytes: HS256's strength is capped by it).
// The ID is derived from the secret, so it is stable across restarts and
// reveals nothing useful about it (a truncated SHA-256).
func NewKey(secret string) (Key, error) {
	if len(secret) < minKeyLen {
		return Key{}, fmt.Errorf("auth: signing secret must be at least %d bytes, got %d", minKeyLen, len(secret))
	}
	sum := sha256.Sum256([]byte("weave-kid:" + secret))
	return Key{ID: hex.EncodeToString(sum[:4]), Secret: []byte(secret)}, nil
}

// keyring signs with keys[0] and verifies with any.
type keyring struct{ keys []Key }

func (k keyring) sign(userID string, now time.Time, ttl time.Duration) (string, time.Time, error) {
	exp := now.Add(ttl)
	jti := make([]byte, 8)
	if _, err := rand.Read(jti); err != nil {
		return "", time.Time{}, err
	}
	claims := jwt.RegisteredClaims{
		Issuer:    issuer,
		Subject:   userID,
		IssuedAt:  jwt.NewNumericDate(now),
		ExpiresAt: jwt.NewNumericDate(exp),
		ID:        hex.EncodeToString(jti),
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	tok.Header["kid"] = k.keys[0].ID
	s, err := tok.SignedString(k.keys[0].Secret)
	return s, exp.Truncate(time.Second), err // JWT times have 1-second resolution
}

// verify checks signature, algorithm, issuer and expiry.
//
// The algorithm is PINNED to HS256. Without that, a classic attack sends a
// token whose header says alg=none (no signature) or swaps the algorithm to
// trick the verifier into using the wrong key type; pinning rejects both.
func (k keyring) verify(raw string, now time.Time) (Identity, error) {
	if raw == "" || len(raw) > maxTokenLen {
		return Identity{}, ErrInvalidToken
	}
	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
		jwt.WithIssuer(issuer),
		jwt.WithExpirationRequired(), // a token with no exp would be valid forever
		jwt.WithTimeFunc(func() time.Time { return now }),
	)
	var claims jwt.RegisteredClaims
	_, err := parser.ParseWithClaims(raw, &claims, func(t *jwt.Token) (any, error) {
		kid, _ := t.Header["kid"].(string)
		for _, key := range k.keys {
			if key.ID == kid {
				return key.Secret, nil
			}
		}
		return nil, errors.New("unknown key id")
	})
	if err != nil || claims.Subject == "" || claims.ExpiresAt == nil {
		return Identity{}, ErrInvalidToken
	}
	return Identity{UserID: claims.Subject, ExpiresAt: claims.ExpiresAt.Time}, nil
}

// randomToken returns 32 random bytes, base64url-encoded (43 chars): used for
// refresh tokens and tickets. 256 bits cannot be guessed.
func randomToken() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b[:]), nil
}

// hashToken is what we store and look up: SHA-256 of the token. No salt and
// no slow hash on purpose: the input is already 256 random bits, so there is
// nothing to brute-force and a fast, deterministic hash lets us look the row up by it.
func hashToken(tok string) []byte {
	sum := sha256.Sum256([]byte(tok))
	return sum[:]
}
