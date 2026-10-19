package meta

import (
	"context"
	"fmt"
)

// AddCollaborator gives userID access to the document, or CHANGES their level
// (and permissions) if they already have some. permissions is free-form
// JSONB for finer flags; nil means none.
//
//	ErrNotFound: the document or the user does not exist
//	ErrInvalid:  unknown level, or the user is the owner (the owner's access is implicit)
func (s *Store) AddCollaborator(ctx context.Context, docID, userID string, level Level, permissions map[string]any) error {
	if !level.valid() {
		return fmt.Errorf("meta: add collaborator: %w: level %q", ErrInvalid, level)
	}
	if permissions == nil {
		permissions = map[string]any{}
	}

	// One statement, so there is no gap between "is this the owner?" and
	// the insert. The WHERE clause is empty (0 rows) if the document is
	// missing OR the user is its owner; we tell those apart afterwards.
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO document_collaborators (document_id, user_id, level, permissions)
		SELECT d.id, $2::uuid, $3, $4::jsonb FROM documents d
		 WHERE d.id = $1 AND d.owner_id <> $2::uuid
		ON CONFLICT (document_id, user_id)
		DO UPDATE SET level = EXCLUDED.level, permissions = EXCLUDED.permissions`,
		docID, userID, string(level), permissions)
	if err != nil {
		return mapErr("add collaborator", err)
	}
	if tag.RowsAffected() == 0 {
		if _, err := s.GetDocument(ctx, docID); err != nil {
			return err // ErrNotFound
		}
		return fmt.Errorf("meta: add collaborator: %w: the owner already has full access", ErrInvalid)
	}
	return nil
}

func (s *Store) RemoveCollaborator(ctx context.Context, docID, userID string) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM document_collaborators WHERE document_id = $1 AND user_id = $2::uuid`, docID, userID)
	if err != nil {
		return mapErr("remove collaborator", err)
	}
	if tag.RowsAffected() == 0 {
		return mapErr("remove collaborator", errNoRows)
	}
	return nil
}

// ListCollaborators returns the document's collaborators, oldest first.
func (s *Store) ListCollaborators(ctx context.Context, docID string) ([]Collaborator, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT user_id::text, level, permissions, added_at
		  FROM document_collaborators WHERE document_id = $1
		 ORDER BY added_at, user_id`, docID)
	if err != nil {
		return nil, mapErr("list collaborators", err)
	}
	defer rows.Close()

	var out []Collaborator
	for rows.Next() {
		var c Collaborator
		var level string
		if err := rows.Scan(&c.UserID, &level, &c.Permissions, &c.AddedAt); err != nil {
			return nil, mapErr("list collaborators", err)
		}
		c.Level = Level(level)
		out = append(out, c)
	}
	return out, mapErr("list collaborators", rows.Err())
}

// AccessFor is THE authorization question: what may this user do with this
// document? (Phase 4h will call it.) One query decides owner / write / read /
// none. ErrNotFound means the document itself is unknown.
func (s *Store) AccessFor(ctx context.Context, docID, userID string) (Access, error) {
	var level *string // NULL when the user is neither owner nor collaborator
	var isOwner bool
	err := s.pool.QueryRow(ctx, `
		SELECT d.owner_id = $2::uuid, c.level
		  FROM documents d
		  LEFT JOIN document_collaborators c ON c.document_id = d.id AND c.user_id = $2::uuid
		 WHERE d.id = $1`, docID, userID).Scan(&isOwner, &level)
	if err != nil {
		return AccessNone, mapErr("access for", err)
	}
	switch {
	case isOwner:
		return AccessOwner, nil
	case level != nil:
		return Access(*level), nil
	default:
		return AccessNone, nil
	}
}

// ListAccessible returns every document the user owns or collaborates on,
// most recently changed first, each tagged with the user's access.
func (s *Store) ListAccessible(ctx context.Context, userID string) ([]AccessibleDocument, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+documentColumns+`, access FROM (
			SELECT d.id, d.owner_id, d.title, d.settings, d.created_at, d.updated_at, d.content_saved_at, 'owner' AS access
			  FROM documents d WHERE d.owner_id = $1::uuid
			UNION ALL
			SELECT d.id, d.owner_id, d.title, d.settings, d.created_at, d.updated_at, d.content_saved_at, c.level
			  FROM documents d JOIN document_collaborators c ON c.document_id = d.id
			 WHERE c.user_id = $1::uuid
		) t
		ORDER BY updated_at DESC, id`, userID)
	if err != nil {
		return nil, mapErr("list accessible", err)
	}
	defer rows.Close()

	var out []AccessibleDocument
	for rows.Next() {
		var ad AccessibleDocument
		var access string
		if err := rows.Scan(&ad.ID, &ad.OwnerID, &ad.Title, &ad.Settings, &ad.CreatedAt, &ad.UpdatedAt, &ad.ContentSavedAt, &access); err != nil {
			return nil, mapErr("list accessible", err)
		}
		ad.Access = Access(access)
		out = append(out, ad)
	}
	return out, mapErr("list accessible", rows.Err())
}