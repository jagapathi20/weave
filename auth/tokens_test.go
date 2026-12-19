package auth

import (
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const secretA = "0123456789abcdef0123456789abcdef-A"
const secretB = "fedcba9876543210fedcba9876543210-B"

func mustKey(t *testing.T, s string) Key {
	t.Helper()
	k, err := NewKey(s)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

var t0 = time.Date(2026, 10, 24, 12, 0, 0, 0, time.UTC)

func TestSignVerifyRoundTrip(t *testing.T) {
	ring := keyring{keys: []Key{mustKey(t, secretA)}}
	tok, exp, err := ring.sign("user-1", t0, 15*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	id, err := ring.verify(tok, t0.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if id.UserID != "user-1" || !id.ExpiresAt.Equal(t0.Add(15*time.Minute)) || !id.ExpiresAt.Equal(exp) {
		t.Fatalf("identity = %+v (exp %v)", id, exp)
	}
}

func TestTokenExpiry(t *testing.T) {
	ring := keyring{keys: []Key{mustKey(t, secretA)}}
	tok, _, _ := ring.sign("u", t0, 15*time.Minute)
	if _, err := ring.verify(tok, t0.Add(15*time.Minute-time.Second)); err != nil {
		t.Fatalf("valid just before expiry: %v", err)
	}
	if _, err := ring.verify(tok, t0.Add(15*time.Minute+time.Second)); err != ErrInvalidToken {
		t.Fatalf("just after expiry: %v, want ErrInvalidToken", err)
	}
}

func b64(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }

// The attacks a JWT verifier must survive.
func TestForgedTokensAreRejected(t *testing.T) {
	keyA := mustKey(t, secretA)
	ring := keyring{keys: []Key{keyA}}
	valid, _, _ := ring.sign("victim", t0, time.Hour)
	parts := strings.Split(valid, ".")
	now := t0.Add(time.Minute)

	claims := jwt.RegisteredClaims{Issuer: issuer, Subject: "victim", ExpiresAt: jwt.NewNumericDate(t0.Add(time.Hour))}
	signWith := func(m jwt.SigningMethod, secret []byte, c jwt.Claims, kid string) string {
		tok := jwt.NewWithClaims(m, c)
		tok.Header["kid"] = kid
		s, err := tok.SignedString(secret)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	noExp := jwt.RegisteredClaims{Issuer: issuer, Subject: "victim"}
	wrongIss := jwt.RegisteredClaims{Issuer: "evil", Subject: "victim", ExpiresAt: claims.ExpiresAt}
	noSub := jwt.RegisteredClaims{Issuer: issuer, ExpiresAt: claims.ExpiresAt}

	cases := map[string]string{
		"alg none, no signature":   b64(`{"alg":"none","typ":"JWT","kid":"`+keyA.ID+`"}`) + "." + parts[1] + ".",
		"alg none, kept signature": b64(`{"alg":"none","typ":"JWT","kid":"`+keyA.ID+`"}`) + "." + parts[1] + "." + parts[2],
		"HS512 with the real key":  signWith(jwt.SigningMethodHS512, keyA.Secret, claims, keyA.ID),
		"HS384 with the real key":  signWith(jwt.SigningMethodHS384, keyA.Secret, claims, keyA.ID),
		"signed with another key":  signWith(jwt.SigningMethodHS256, []byte(secretB), claims, keyA.ID),
		"unknown key id":           signWith(jwt.SigningMethodHS256, keyA.Secret, claims, "deadbeef"),
		"missing key id":           signWith(jwt.SigningMethodHS256, keyA.Secret, claims, ""),
		"no exp (valid forever)":   signWith(jwt.SigningMethodHS256, keyA.Secret, noExp, keyA.ID),
		"wrong issuer":             signWith(jwt.SigningMethodHS256, keyA.Secret, wrongIss, keyA.ID),
		"no subject":               signWith(jwt.SigningMethodHS256, keyA.Secret, noSub, keyA.ID),
		"payload swapped":          parts[0] + "." + b64(`{"iss":"weave","sub":"admin","exp":99999999999}`) + "." + parts[2],
		"signature flipped":        parts[0] + "." + parts[1] + "." + flipFirst(parts[2]),
		"signature stripped":       parts[0] + "." + parts[1] + ".",
		"empty":                    "",
		"garbage":                  "not.a.jwt",
		"one part":                 "abc",
		"oversized":                valid + strings.Repeat("A", maxTokenLen),
	}
	for name, tok := range cases {
		if id, err := ring.verify(tok, now); err == nil {
			t.Errorf("%s: ACCEPTED as %+v", name, id)
		}
	}
	// control: the untampered token still passes
	if _, err := ring.verify(valid, now); err != nil {
		t.Fatalf("control failed: %v", err)
	}
}

// flipFirst changes a character that carries real signature bits.
func flipFirst(s string) string {
	b := []byte(s)
	if b[0] == 'A' {
		b[0] = 'B'
	} else {
		b[0] = 'A'
	}
	return string(b)
}

// A 32-byte signature is 43 base64url characters; the last one carries only 4
// real bits, so several spellings decode to the SAME signature. Such a token
// is a different string but not a forgery. The lesson (and why this test is
// here): never use the raw token text as a unique identifier, for instance in a denylist.
func TestTokenTextIsMalleableButNotForgeable(t *testing.T) {
	ring := keyring{keys: []Key{mustKey(t, secretA)}}
	tok, _, _ := ring.sign("u", t0, time.Hour)
	parts := strings.Split(tok, ".")
	last := parts[2][len(parts[2])-1]
	var variants int
	for _, c := range []byte("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_") {
		if c == last {
			continue
		}
		variant := parts[0] + "." + parts[1] + "." + parts[2][:len(parts[2])-1] + string(c)
		if id, err := ring.verify(variant, t0); err == nil {
			variants++
			if id.UserID != "u" {
				t.Fatalf("a variant verified as a DIFFERENT identity: %+v", id)
			}
		}
	}
	if variants == 0 || variants > 3 {
		t.Fatalf("%d spellings of the last character verified; expected 1-3 (only the 2 padding bits are free)", variants)
	}
}

// Rotation: new tokens use the new key, old tokens keep working while the old
// key is still in the ring, and stop once it is removed.
func TestKeyRotation(t *testing.T) {
	oldK, newK := mustKey(t, secretA), mustKey(t, secretB)
	if oldK.ID == newK.ID {
		t.Fatal("distinct secrets produced the same key id")
	}
	oldTok, _, _ := keyring{keys: []Key{oldK}}.sign("u", t0, time.Hour)

	during := keyring{keys: []Key{newK, oldK}}
	if _, err := during.verify(oldTok, t0); err != nil {
		t.Fatalf("old token during rotation: %v", err)
	}
	newTok, _, _ := during.sign("u", t0, time.Hour)
	hdr, _, _ := jwt.NewParser().ParseUnverified(newTok, &jwt.RegisteredClaims{})
	if hdr.Header["kid"] != newK.ID {
		t.Fatalf("new token signed with kid %v, want the NEW key %s", hdr.Header["kid"], newK.ID)
	}
	after := keyring{keys: []Key{newK}}
	if _, err := after.verify(oldTok, t0); err != ErrInvalidToken {
		t.Fatalf("old token after the old key was removed: %v", err)
	}
	if _, err := after.verify(newTok, t0); err != nil {
		t.Fatalf("new token after rotation: %v", err)
	}
}

func TestNewKeyRejectsShortSecrets(t *testing.T) {
	if _, err := NewKey("too short"); err == nil {
		t.Fatal("a 9-byte secret was accepted")
	}
	if _, err := NewKey(strings.Repeat("a", 32)); err != nil {
		t.Fatal(err)
	}
}

func TestRandomTokensAreDistinctAndHashesStable(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 1000; i++ {
		tok, err := randomToken()
		if err != nil || len(tok) != 43 || seen[tok] {
			t.Fatalf("token %d: %q %v (dup=%v)", i, tok, err, seen[tok])
		}
		seen[tok] = true
	}
	if string(hashToken("a")) != string(hashToken("a")) || string(hashToken("a")) == string(hashToken("b")) {
		t.Fatal("hashToken must be deterministic and distinguish inputs")
	}
}
