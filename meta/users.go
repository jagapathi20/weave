package meta

import (
	"context"
	"strings"
)

const userColumns = "id::text, email, display_name, created_at"

// CreateUser inserts a user. Emails are unique ignoring case; a duplicate is ErrConflict.
func (s *Store) CreateUser(ctx context.Context, email, displayName string) (User, error) {
	email = strings.TrimSpace(email)
	var u User
	err := s.pool.QueryRow(ctx,
		`INSERT INTO users (email, display_name) VALUES ($1, $2) RETURNING `+userColumns,
		email, strings.TrimSpace(displayName),
	).Scan(&u.ID, &u.Email, &u.DisplayName, &u.CreatedAt)
	if err != nil {
		return User{}, mapErr("create user", err)
	}
	return u, nil
}

func (s *Store) GetUser(ctx context.Context, id string) (User, error) {
	var u User
	err := s.pool.QueryRow(ctx, `SELECT `+userColumns+` FROM users WHERE id = $1`, id).
		Scan(&u.ID, &u.Email, &u.DisplayName, &u.CreatedAt)
	if err != nil {
		return User{}, mapErr("get user", err)
	}
	return u, nil
}

// GetUserByEmail matches ignoring case (it uses the users_email_lower_key index).
func (s *Store) GetUserByEmail(ctx context.Context, email string) (User, error) {
	var u User
	err := s.pool.QueryRow(ctx, `SELECT `+userColumns+` FROM users WHERE lower(email) = lower($1)`, strings.TrimSpace(email)).
		Scan(&u.ID, &u.Email, &u.DisplayName, &u.CreatedAt)
	if err != nil {
		return User{}, mapErr("get user by email", err)
	}
	return u, nil
}
