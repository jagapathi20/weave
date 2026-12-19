package meta

import (
	"context"
	"fmt"
	"strings"
)

const documentColumns = "id, owner_id::text, title, settings, link_access, created_at, updated_at, content_saved_at"

type rowScanner interface{ Scan(dest ...any) error }

func scanDocument(r rowScanner, d *Document) error {
	var link string
	err := r.Scan(&d.ID, &d.OwnerID, &d.Title, &d.Settings, &link, &d.CreatedAt, &d.UpdatedAt, &d.ContentSavedAt)
	d.LinkAccess = Access(link)
	return err
}

// CreateDocument registers a document id with its owner.
//
//	ErrConflict: the id is taken
//	ErrNotFound: the owner does not exist
//	ErrInvalid:  the id is not 1-64 chars of [A-Za-z0-9_-], or the title is too long
func (s *Store) CreateDocument(ctx context.Context, id, ownerID, title string) (Document, error) {
	var d Document
	err := scanDocument(s.pool.QueryRow(ctx,
		`INSERT INTO documents (id, owner_id, title) VALUES ($1, $2::uuid, $3) RETURNING `+documentColumns,
		id, ownerID, strings.TrimSpace(title)), &d)
	if err != nil {
		return Document{}, mapErr("create document", err)
	}
	return d, nil
}

func (s *Store) GetDocument(ctx context.Context, id string) (Document, error) {
	var d Document
	if err := scanDocument(s.pool.QueryRow(ctx, `SELECT `+documentColumns+` FROM documents WHERE id = $1`, id), &d); err != nil {
		return Document{}, mapErr("get document", err)
	}
	return d, nil
}

// DeleteDocument removes the document row; its collaborator rows go with it
// (ON DELETE CASCADE). The stored snapshot in R2 is NOT touched here.
func (s *Store) DeleteDocument(ctx context.Context, id string) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM documents WHERE id = $1`, id)
	if err != nil {
		return mapErr("delete document", err)
	}
	if tag.RowsAffected() == 0 {
		return mapErr("delete document", errNoRows)
	}
	return nil
}

// UpdateSettings merges patch into the document's settings (JSONB) and
// returns the new settings.
//
// The merge is SHALLOW, done by Postgres' `||` operator: a top-level key in
// patch replaces that key's whole value (a nested object is replaced, not
// merged); keys not mentioned are untouched; a patch value of nil stores JSON
// null (it does not delete the key).
func (s *Store) UpdateSettings(ctx context.Context, id string, patch map[string]any) (map[string]any, error) {
	if patch == nil {
		patch = map[string]any{}
	}
	var out map[string]any
	err := s.pool.QueryRow(ctx,
		`UPDATE documents SET settings = settings || $2::jsonb, updated_at = now()
		  WHERE id = $1 RETURNING settings`, id, patch).Scan(&out)
	if err != nil {
		return nil, mapErr("update settings", err)
	}
	return out, nil
}

// TouchContentSaved records "a snapshot of this document was just made
// durable". It is called after every successful flush, so it must be cheap and
// must never fail a flush: a document that has no metadata row simply matches
// nothing, which is NOT an error (documents can still exist without metadata
// until authentication makes registration mandatory).
func (s *Store) TouchContentSaved(ctx context.Context, id string) error {
	_, err := s.pool.Exec(ctx, `UPDATE documents SET content_saved_at = now() WHERE id = $1`, id)
	return mapErr("touch content saved", err)
}

// SetLinkAccess sets what any signed-in user may do with the document by
// knowing its id: AccessNone, AccessRead or AccessWrite.
//
//	ErrInvalid:  any other value (in particular AccessOwner, which a link can never grant)
//	ErrNotFound: no such document
func (s *Store) SetLinkAccess(ctx context.Context, id string, a Access) error {
	if !a.validLink() {
		return fmt.Errorf("meta: set link access: %w: %q", ErrInvalid, a)
	}
	tag, err := s.pool.Exec(ctx, `UPDATE documents SET link_access = $2, updated_at = now() WHERE id = $1`, id, string(a))
	if err != nil {
		return mapErr("set link access", err)
	}
	if tag.RowsAffected() == 0 {
		return mapErr("set link access", errNoRows)
	}
	return nil
}
