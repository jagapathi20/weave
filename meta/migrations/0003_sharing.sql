-- Weave metadata schema, version 3: link sharing.
--
-- link_access is what ANY signed-in user (guests included) may do with the
-- document just by knowing its id: none (only the owner and explicit
-- collaborators), read, or write. A real column rather than a settings key
-- because authorization filters on it and the database should enforce the
-- allowed values.
ALTER TABLE documents
    ADD COLUMN link_access TEXT NOT NULL DEFAULT 'none'
    CHECK (link_access IN ('none', 'read', 'write'));