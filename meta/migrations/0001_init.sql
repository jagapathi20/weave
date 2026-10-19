-- Weave metadata schema, version 1.
--
-- What goes in a COLUMN vs in JSONB:
--   * anything we constrain, join on, or filter by (owner, access level, ids,
--     timestamps) is a real column, so the database can enforce it;
--   * open-ended, evolving bag-of-options data (per-document settings,
--     fine-grained per-collaborator flags) is JSONB, so adding an option never
--     needs a migration.

CREATE TABLE users (
    id           UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    email        TEXT        NOT NULL CHECK (char_length(email) BETWEEN 3 AND 254 AND position('@' in email) > 1),
    display_name TEXT        NOT NULL DEFAULT '' CHECK (char_length(display_name) <= 100),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Emails are unique ignoring case ("A@x.com" and "a@x.com" are the same person).
CREATE UNIQUE INDEX users_email_lower_key ON users (lower(email));

CREATE TABLE documents (
    -- Same rule as ws.ValidDocID (1-64 chars of [A-Za-z0-9_-]), enforced here too
    -- so no code path can ever store an id the websocket layer would reject.
    id               TEXT        PRIMARY KEY CHECK (id ~ '^[A-Za-z0-9_-]{1,64}$'),
    -- RESTRICT: a user who still owns documents cannot be deleted by accident.
    owner_id         UUID        NOT NULL REFERENCES users (id) ON DELETE RESTRICT,
    title            TEXT        NOT NULL DEFAULT '' CHECK (char_length(title) <= 200),
    settings         JSONB       NOT NULL DEFAULT '{}'::jsonb
                     CHECK (jsonb_typeof(settings) = 'object' AND octet_length(settings::text) <= 16384),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),  -- last change to this METADATA row
    content_saved_at TIMESTAMPTZ                          -- last successful snapshot flush (NULL = never)
);

CREATE INDEX documents_owner_idx ON documents (owner_id);

-- Many-to-many: which users (besides the owner) may open which documents.
-- The owner is implicit and is deliberately NOT stored here.
CREATE TABLE document_collaborators (
    document_id TEXT        NOT NULL REFERENCES documents (id) ON DELETE CASCADE,
    user_id     UUID        NOT NULL REFERENCES users (id)     ON DELETE CASCADE,
    level       TEXT        NOT NULL CHECK (level IN ('read', 'write')),
    permissions JSONB       NOT NULL DEFAULT '{}'::jsonb
                CHECK (jsonb_typeof(permissions) = 'object' AND octet_length(permissions::text) <= 4096),
    added_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (document_id, user_id)
);

-- "Which documents can this user open?" looks up by user_id, which the
-- composite primary key (document_id, user_id) cannot serve.
CREATE INDEX document_collaborators_user_idx ON document_collaborators (user_id);