package meta

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// Refresh-token outcomes. They are separate sentinels because the caller
// must treat them differently (see auth.Service.Refresh).
var (
	// ErrTokenInvalid: unknown, expired or already-revoked token.
	ErrTokenInvalid = errors.New("meta: refresh token invalid")
	// ErrTokenReused: a token that was already exchanged was presented AGAIN,
	// outside the grace window. Its whole family has been revoked.
	ErrTokenReused = errors.New("meta: refresh token reused")
	// ErrTokenRace: an already-exchanged token was presented again within the
	// grace window (two tabs refreshing at once). Nothing was revoked.
	ErrTokenRace = errors.New("meta: refresh token exchanged concurrently")
)

// CreateUserWithPassword registers a user that can log in with passwordHash
// (an encoded argon2id hash). A duplicate email (ignoring case) is ErrConflict.
func (s *Store) CreateUserWithPassword(ctx context.Context, email, displayName, passwordHash string) (User, error) {
	var u User
	err := s.pool.QueryRow(ctx,
		`INSERT INTO users (email, display_name, password_hash) VALUES ($1, $2, $3) RETURNING `+userColumns,
		strings.TrimSpace(email), strings.TrimSpace(displayName), passwordHash,
	).Scan(&u.ID, &u.Email, &u.DisplayName, &u.CreatedAt)
	if err != nil {
		return User{}, mapErr("create user with password", err)
	}
	return u, nil
}

// CreateGuest registers a password-less throw-away user. The caller supplies a
// random, never-reused email local part so it cannot collide with a real one.
func (s *Store) CreateGuest(ctx context.Context, email, displayName string) (User, error) {
	var u User
	err := s.pool.QueryRow(ctx,
		`INSERT INTO users (email, display_name, is_guest) VALUES ($1, $2, true) RETURNING `+userColumns,
		email, strings.TrimSpace(displayName),
	).Scan(&u.ID, &u.Email, &u.DisplayName, &u.CreatedAt)
	if err != nil {
		return User{}, mapErr("create guest", err)
	}
	return u, nil
}

// LoginRecord is what a login attempt needs: the user and their password hash
// ("" when the account has no password).
type LoginRecord struct {
	User         User
	PasswordHash string
	IsGuest      bool
}

// LoginRecordByEmail looks a user up (ignoring case) for a login attempt.
func (s *Store) LoginRecordByEmail(ctx context.Context, email string) (LoginRecord, error) {
	var r LoginRecord
	var hash *string
	err := s.pool.QueryRow(ctx,
		`SELECT `+userColumns+`, password_hash, is_guest FROM users WHERE lower(email) = lower($1)`,
		strings.TrimSpace(email),
	).Scan(&r.User.ID, &r.User.Email, &r.User.DisplayName, &r.User.CreatedAt, &hash, &r.IsGuest)
	if err != nil {
		return LoginRecord{}, mapErr("login record", err)
	}
	if hash != nil {
		r.PasswordHash = *hash
	}
	return r, nil
}

// IsGuest reports whether the user is a guest (ErrNotFound if unknown).
func (s *Store) IsGuest(ctx context.Context, userID string) (bool, error) {
	var g bool
	err := s.pool.QueryRow(ctx, `SELECT is_guest FROM users WHERE id = $1::uuid`, userID).Scan(&g)
	return g, mapErr("is guest", err)
}

// StartRefreshFamily stores the first refresh token of a new login (a new family).
func (s *Store) StartRefreshFamily(ctx context.Context, userID string, hash []byte, expires time.Time) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO refresh_tokens (user_id, family_id, token_hash, expires_at)
		 VALUES ($1::uuid, gen_random_uuid(), $2, $3)`, userID, hash, expires)
	return mapErr("start refresh family", err)
}

// RotateRefreshToken exchanges oldHash for newHash, atomically.
//
// One transaction, with the old row locked (SELECT ... FOR UPDATE): two
// concurrent exchanges of the same token are serialised, so exactly one wins
// and the other sees "already used". now is passed in (not read from the
// database) so tests can control time.
//
//	ErrTokenInvalid: unknown, expired, or its family is revoked
//	ErrTokenRace:    already used, but less than grace ago (nothing revoked)
//	ErrTokenReused:  already used longer ago: the family is revoked (and the
//	                 revocation IS committed, even though an error is returned)
func (s *Store) RotateRefreshToken(ctx context.Context, oldHash, newHash []byte, newExpires, now time.Time, grace time.Duration) (userID string, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return "", mapErr("rotate refresh token", err)
	}
	defer tx.Rollback(ctx)

	var family string
	var expires time.Time
	var used, revoked *time.Time
	err = tx.QueryRow(ctx,
		`SELECT user_id::text, family_id::text, expires_at, used_at, revoked_at
		   FROM refresh_tokens WHERE token_hash = $1 FOR UPDATE`, oldHash,
	).Scan(&userID, &family, &expires, &used, &revoked)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrTokenInvalid
	}
	if err != nil {
		return "", mapErr("rotate refresh token", err)
	}

	switch {
	case revoked != nil, !expires.After(now):
		return "", ErrTokenInvalid
	case used != nil && now.Sub(*used) <= grace:
		return "", ErrTokenRace
	case used != nil:
		if _, err := tx.Exec(ctx,
			`UPDATE refresh_tokens SET revoked_at = $2 WHERE family_id = $1::uuid AND revoked_at IS NULL`, family, now); err != nil {
			return "", mapErr("revoke reused family", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return "", mapErr("revoke reused family", err)
		}
		return "", ErrTokenReused
	}

	if _, err := tx.Exec(ctx, `UPDATE refresh_tokens SET used_at = $2 WHERE token_hash = $1`, oldHash, now); err != nil {
		return "", mapErr("rotate refresh token", err)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO refresh_tokens (user_id, family_id, token_hash, expires_at) VALUES ($1::uuid, $2::uuid, $3, $4)`,
		userID, family, newHash, newExpires); err != nil {
		return "", mapErr("rotate refresh token", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return "", mapErr("rotate refresh token", err)
	}
	return userID, nil
}

// RevokeRefreshFamily revokes every token in the family of the given token
// (logout). Unknown tokens are not an error: logout is idempotent and must not
// reveal whether a token existed.
func (s *Store) RevokeRefreshFamily(ctx context.Context, hash []byte, now time.Time) error {
	_, err := s.pool.Exec(ctx,
		`UPDATE refresh_tokens SET revoked_at = $2
		  WHERE revoked_at IS NULL AND family_id = (SELECT family_id FROM refresh_tokens WHERE token_hash = $1)`,
		hash, now)
	return mapErr("revoke refresh family", err)
}

// PurgeExpired deletes refresh tokens that have expired (an expired token is
// useless AND can no longer be reuse-checked, so the row has no purpose) and
// guest users created before guestCutoff that own no documents (documents.owner_id
// is ON DELETE RESTRICT; a guest with documents is kept).
func (s *Store) PurgeExpired(ctx context.Context, now, guestCutoff time.Time) (tokens, guests int64, err error) {
	tag, err := s.pool.Exec(ctx, `DELETE FROM refresh_tokens WHERE expires_at < $1`, now)
	if err != nil {
		return 0, 0, mapErr("purge refresh tokens", err)
	}
	tokens = tag.RowsAffected()
	tag, err = s.pool.Exec(ctx,
		`DELETE FROM users u WHERE u.is_guest AND u.created_at < $1
		    AND NOT EXISTS (SELECT 1 FROM documents d WHERE d.owner_id = u.id)
		    AND NOT EXISTS (SELECT 1 FROM document_collaborators c WHERE c.user_id = u.id)`, guestCutoff)
	if err != nil {
		return tokens, 0, mapErr("purge guests", err)
	}
	return tokens, tag.RowsAffected(), nil
}
