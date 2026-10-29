-- Weave metadata schema, version 2: authentication.
--
-- Passwords: only an argon2id hash is stored, never the password. NULL means
-- "this account cannot log in with a password" (guest accounts, and any user
-- created before authentication existed).
ALTER TABLE users
    ADD COLUMN password_hash TEXT,
    ADD COLUMN is_guest      BOOLEAN NOT NULL DEFAULT false;

-- A guest has no password, by construction. Enforced here so no code path can
-- create a guest that could be logged into with some default password.
ALTER TABLE users
    ADD CONSTRAINT users_guest_has_no_password CHECK (NOT is_guest OR password_hash IS NULL);

-- Refresh tokens are SERVER-TRACKED, which is what makes them revocable.
--
-- token_hash is SHA-256 of the token. The token itself is 32 random bytes, so
-- a fast hash is enough (there is nothing to brute-force, unlike a password);
-- a leaked table cannot be replayed because the tokens are not in it.
--
-- family_id groups a chain of rotations: every refresh marks the old row used
-- and inserts a new row in the same family. Presenting an ALREADY-USED token
-- means two parties hold copies (a thief and the owner), so the whole family
-- is revoked.
CREATE TABLE refresh_tokens (
    id         UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id    UUID        NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    family_id  UUID        NOT NULL,
    token_hash BYTEA       NOT NULL CHECK (octet_length(token_hash) = 32),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL,
    used_at    TIMESTAMPTZ,   -- set when this token was exchanged for the next one
    revoked_at TIMESTAMPTZ    -- set on every row of a family when it is revoked
);

CREATE UNIQUE INDEX refresh_tokens_hash_key   ON refresh_tokens (token_hash);
CREATE INDEX        refresh_tokens_family_idx ON refresh_tokens (family_id);
CREATE INDEX        refresh_tokens_user_idx   ON refresh_tokens (user_id);
CREATE INDEX        refresh_tokens_expires_idx ON refresh_tokens (expires_at);