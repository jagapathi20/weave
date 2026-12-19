// Package docs is the HTTP API for documents and who may open them:
// create, list, inspect, share by link, add and remove collaborators, delete.
//
// It never decides authorization itself. It asks meta.Store.AccessFor (the
// ONE authorization question, the same one the WebSocket layer asks), and it
// announces every change through a perms.Notifier so open connections react
// immediately.
package docs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jagapathi20/weave/auth"
	"github.com/jagapathi20/weave/meta"
	"github.com/jagapathi20/weave/perms"
)

// Store is what the API needs from the database; *meta.Store implements it.
type Store interface {
	CreateDocument(ctx context.Context, id, ownerID, title string) (meta.Document, error)
	GetDocument(ctx context.Context, id string) (meta.Document, error)
	DeleteDocument(ctx context.Context, id string) error
	SetLinkAccess(ctx context.Context, id string, a meta.Access) error
	AccessFor(ctx context.Context, docID, userID string) (meta.Access, error)
	ListAccessible(ctx context.Context, userID string) ([]meta.AccessibleDocument, error)
	AddCollaborator(ctx context.Context, docID, userID string, level meta.Level, permissions map[string]any) error
	RemoveCollaborator(ctx context.Context, docID, userID string) error
	ListCollaboratorDetails(ctx context.Context, docID string) ([]meta.CollaboratorDetail, error)
	GetUserByEmail(ctx context.Context, email string) (meta.User, error)
	IsGuest(ctx context.Context, userID string) (bool, error)
}

var _ Store = (*meta.Store)(nil)

// Verifier checks an access token. *auth.Service implements it.
type Verifier interface {
	VerifyAccess(token string) (auth.Identity, error)
}

type Config struct {
	Store    Store
	Verifier Verifier
	Notifier perms.Notifier // announces permission changes; nil disables notifications
	Limiter  auth.Limiter   // abuse limits; nil disables them
	Logf     func(format string, args ...any)
}

type Handler struct {
	cfg Config
}

func NewHandler(cfg Config) *Handler {
	if cfg.Logf == nil {
		cfg.Logf = log.Printf
	}
	return &Handler{cfg: cfg}
}

const (
	maxBodyBytes   = 4096
	requestTimeout = 10 * time.Second

	createLimit  = 20 // documents per user per hour
	inviteLimit  = 30 // collaborator additions per user per hour (also caps email probing)
	limitWindow  = time.Hour
	idRandomBits = 12 // bytes: 96 bits
)

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	r = r.WithContext(ctx)

	uid, ok := h.authenticate(w, r)
	if !ok {
		return
	}

	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/") // ["docs", id, "collaborators", userID]
	switch {
	case len(parts) == 1 && parts[0] == "docs":
		switch r.Method {
		case http.MethodPost:
			h.create(w, r, uid)
		case http.MethodGet:
			h.list(w, r, uid)
		default:
			methodNotAllowed(w, "GET, POST")
		}
	case len(parts) == 2 && parts[0] == "docs":
		switch r.Method {
		case http.MethodGet:
			h.get(w, r, uid, parts[1])
		case http.MethodPatch:
			h.patch(w, r, uid, parts[1])
		case http.MethodDelete:
			h.deleteDoc(w, r, uid, parts[1])
		default:
			methodNotAllowed(w, "GET, PATCH, DELETE")
		}
	case len(parts) == 3 && parts[0] == "docs" && parts[2] == "collaborators":
		if r.Method != http.MethodPut {
			methodNotAllowed(w, "PUT")
			return
		}
		h.addCollaborator(w, r, uid, parts[1])
	case len(parts) == 4 && parts[0] == "docs" && parts[2] == "collaborators":
		if r.Method != http.MethodDelete {
			methodNotAllowed(w, "DELETE")
			return
		}
		h.removeCollaborator(w, r, uid, parts[1], parts[3])
	default:
		writeErr(w, http.StatusNotFound, "not_found", "no such endpoint")
	}
}

// ---- endpoints ---------------------------------------------------------------

// create makes a new document owned by the caller. The id is ALWAYS generated
// here (96 random bits), never chosen by the client:
//   - a client-chosen id could be one that was deleted earlier, whose old
//     snapshot still sits in object storage, so a new owner would open the
//     PREVIOUS owner's content;
//   - ids like "demo" or "admin" could be squatted.
//
// Guests cannot create documents: it keeps throw-away accounts from filling the
// database, and it removes an email-probing channel (see addCollaborator).
func (h *Handler) create(w http.ResponseWriter, r *http.Request, uid string) {
	var in struct {
		Title string `json:"title"`
	}
	if !readJSON(w, r, &in, true) {
		return
	}
	if guest, err := h.cfg.Store.IsGuest(r.Context(), uid); err != nil {
		h.fail(w, err)
		return
	} else if guest {
		writeErr(w, http.StatusForbidden, "guest_forbidden", "guest accounts cannot create documents; register to create your own")
		return
	}
	if !h.allow(w, r, "docs:create:"+uid, createLimit) {
		return
	}
	id, err := newDocID()
	if err != nil {
		h.fail(w, err)
		return
	}
	d, err := h.cfg.Store.CreateDocument(r.Context(), id, uid, in.Title)
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, toJSON(d, meta.AccessOwner, nil))
}

func (h *Handler) list(w http.ResponseWriter, r *http.Request, uid string) {
	ds, err := h.cfg.Store.ListAccessible(r.Context(), uid)
	if err != nil {
		h.fail(w, err)
		return
	}
	out := make([]docJSON, 0, len(ds))
	for _, d := range ds {
		out = append(out, toJSON(d.Document, d.Access, nil))
	}
	writeJSON(w, http.StatusOK, out)
}

// get returns one document and the caller's access to it. Only the owner also
// sees the collaborators (their emails are other people's personal data).
func (h *Handler) get(w http.ResponseWriter, r *http.Request, uid, id string) {
	access, ok := h.requireAccess(w, r, uid, id, meta.AccessRead)
	if !ok {
		return
	}
	d, err := h.cfg.Store.GetDocument(r.Context(), id)
	if err != nil {
		h.fail(w, err)
		return
	}
	var collabs []collabJSON
	if access == meta.AccessOwner {
		cs, err := h.cfg.Store.ListCollaboratorDetails(r.Context(), id)
		if err != nil {
			h.fail(w, err)
			return
		}
		collabs = toCollabJSON(cs)
	}
	writeJSON(w, http.StatusOK, toJSON(d, access, collabs))
}

// patch changes link sharing (owner only) and announces it to everyone
// connected to the document: some of them may have relied on the link.
func (h *Handler) patch(w http.ResponseWriter, r *http.Request, uid, id string) {
	var in struct {
		LinkAccess *string `json:"linkAccess"`
	}
	if !readJSON(w, r, &in, true) {
		return
	}
	if in.LinkAccess == nil {
		writeErr(w, http.StatusBadRequest, "invalid_input", `nothing to change: send {"linkAccess": "none" | "read" | "write"}`)
		return
	}
	link := meta.Access(*in.LinkAccess)
	if link != meta.AccessNone && link != meta.AccessRead && link != meta.AccessWrite {
		writeErr(w, http.StatusBadRequest, "invalid_input", `linkAccess must be "none", "read" or "write"`)
		return
	}
	if _, ok := h.requireAccess(w, r, uid, id, meta.AccessOwner); !ok {
		return
	}
	if err := h.cfg.Store.SetLinkAccess(r.Context(), id, link); err != nil {
		h.fail(w, err)
		return
	}
	h.announce(perms.Event{DocID: id, UserID: perms.AllUsers})
	d, err := h.cfg.Store.GetDocument(r.Context(), id)
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toJSON(d, meta.AccessOwner, nil))
}

// addCollaborator grants (or changes) another user's access, by email.
//
// Looking a user up by email tells the owner whether that email is registered.
// That is inherent to inviting by email; it is capped by the per-user invite
// limit, and guests cannot reach it (they cannot own documents).
func (h *Handler) addCollaborator(w http.ResponseWriter, r *http.Request, uid, id string) {
	var in struct {
		Email string `json:"email"`
		Level string `json:"level"`
	}
	if !readJSON(w, r, &in, true) {
		return
	}
	level := meta.Level(in.Level)
	if level != meta.LevelRead && level != meta.LevelWrite {
		writeErr(w, http.StatusBadRequest, "invalid_input", `level must be "read" or "write"`)
		return
	}
	if _, ok := h.requireAccess(w, r, uid, id, meta.AccessOwner); !ok {
		return
	}
	if !h.allow(w, r, "docs:invite:"+uid, inviteLimit) {
		return
	}
	target, err := h.cfg.Store.GetUserByEmail(r.Context(), in.Email)
	if errors.Is(err, meta.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "user_not_found", "no registered user has that email")
		return
	}
	if err != nil {
		h.fail(w, err)
		return
	}
	if err := h.cfg.Store.AddCollaborator(r.Context(), id, target.ID, level, nil); err != nil {
		if errors.Is(err, meta.ErrInvalid) { // the owner cannot be a collaborator
			writeErr(w, http.StatusBadRequest, "invalid_input", "the owner already has full access")
			return
		}
		h.fail(w, err)
		return
	}
	h.announce(perms.Event{DocID: id, UserID: target.ID})
	cs, err := h.cfg.Store.ListCollaboratorDetails(r.Context(), id)
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toCollabJSON(cs))
}

func (h *Handler) removeCollaborator(w http.ResponseWriter, r *http.Request, uid, id, target string) {
	if _, ok := h.requireAccess(w, r, uid, id, meta.AccessOwner); !ok {
		return
	}
	err := h.cfg.Store.RemoveCollaborator(r.Context(), id, target)
	switch {
	case errors.Is(err, meta.ErrNotFound), errors.Is(err, meta.ErrInvalid): // not a collaborator, or not even a uuid
		writeErr(w, http.StatusNotFound, "not_a_collaborator", "that user is not a collaborator on this document")
		return
	case err != nil:
		h.fail(w, err)
		return
	}
	h.announce(perms.Event{DocID: id, UserID: target})
	w.WriteHeader(http.StatusNoContent)
}

// deleteDoc removes the document row (and its collaborators). The stored
// snapshot in object storage is NOT deleted here: that is garbage to collect
// later, harmless because ids are never reused (see create).
func (h *Handler) deleteDoc(w http.ResponseWriter, r *http.Request, uid, id string) {
	if _, ok := h.requireAccess(w, r, uid, id, meta.AccessOwner); !ok {
		return
	}
	if err := h.cfg.Store.DeleteDocument(r.Context(), id); err != nil {
		h.fail(w, err)
		return
	}
	h.announce(perms.Event{DocID: id, UserID: perms.AllUsers})
	w.WriteHeader(http.StatusNoContent)
}

// ---- shared helpers ------------------------------------------------------------

// requireAccess asks the one authorization question and writes the refusal.
//
//	no such document, or no access at all   -> 404 (the same answer for both:
//	                                            a 403 would confirm the id exists)
//	has access, but less than `need`        -> 403 (they can already see it exists)
func (h *Handler) requireAccess(w http.ResponseWriter, r *http.Request, uid, id string, need meta.Access) (meta.Access, bool) {
	access, err := h.cfg.Store.AccessFor(r.Context(), id, uid)
	switch {
	case errors.Is(err, meta.ErrNotFound), errors.Is(err, meta.ErrInvalid), err == nil && !access.CanRead():
		writeErr(w, http.StatusNotFound, "not_found", "document not found")
		return meta.AccessNone, false
	case err != nil:
		h.fail(w, err)
		return meta.AccessNone, false
	case need == meta.AccessOwner && access != meta.AccessOwner:
		writeErr(w, http.StatusForbidden, "forbidden", "only the owner can do that")
		return access, false
	}
	return access, true
}

// announce tells every instance that permissions changed. The database change
// is already committed, so a failed announcement must not fail the request;
// affected connections then catch up at their next re-auth (a few minutes at most).
func (h *Handler) announce(e perms.Event) {
	if h.cfg.Notifier == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := h.cfg.Notifier.Notify(ctx, e); err != nil {
		h.cfg.Logf("docs: could not announce permission change for doc %q (open connections will catch up at their next re-auth): %v", e.DocID, err)
	}
}

// allow enforces a per-key hourly limit; a limiter outage fails OPEN (logged).
func (h *Handler) allow(w http.ResponseWriter, r *http.Request, key string, limit int) bool {
	if h.cfg.Limiter == nil {
		return true
	}
	n, ttl, err := h.cfg.Limiter.Count(r.Context(), key)
	if err != nil {
		h.cfg.Logf("docs: rate limiter unavailable, allowing request: %v", err)
		return true
	}
	if n >= limit {
		secs := int((ttl + time.Second - 1) / time.Second)
		if secs < 1 {
			secs = 1
		}
		w.Header().Set("Retry-After", strconv.Itoa(secs))
		writeErr(w, http.StatusTooManyRequests, "rate_limited", "too many requests, slow down")
		return false
	}
	if err := h.cfg.Limiter.Incr(r.Context(), key, limitWindow); err != nil {
		h.cfg.Logf("docs: rate limiter unavailable, not counting: %v", err)
	}
	return true
}

func (h *Handler) authenticate(w http.ResponseWriter, r *http.Request) (string, bool) {
	id, err := h.cfg.Verifier.VerifyAccess(auth.BearerToken(r))
	if err != nil {
		w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
		writeErr(w, http.StatusUnauthorized, "invalid_token", "invalid or expired token")
		return "", false
	}
	return id.UserID, true
}

func newDocID() (string, error) {
	b := make([]byte, idRandomBits)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return "d-" + hex.EncodeToString(b), nil
}

// fail maps unexpected errors; internal details are logged, never returned.
func (h *Handler) fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, meta.ErrInvalid):
		writeErr(w, http.StatusBadRequest, "invalid_input", "invalid input (title too long?)")
	case errors.Is(err, meta.ErrConflict):
		writeErr(w, http.StatusConflict, "conflict", "conflict")
	case errors.Is(err, meta.ErrNotFound):
		writeErr(w, http.StatusNotFound, "not_found", "not found")
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		w.Header().Set("Retry-After", "1")
		writeErr(w, http.StatusServiceUnavailable, "busy", "temporarily unavailable, retry shortly")
	default:
		h.cfg.Logf("docs: internal error: %v", err)
		writeErr(w, http.StatusInternalServerError, "internal", "internal error")
	}
}

// ---- JSON ------------------------------------------------------------------

type docJSON struct {
	ID            string       `json:"id"`
	Title         string       `json:"title"`
	OwnerID       string       `json:"ownerId"`
	LinkAccess    string       `json:"linkAccess"`
	Access        string       `json:"access"` // the CALLER's access
	CreatedAt     time.Time    `json:"createdAt"`
	UpdatedAt     time.Time    `json:"updatedAt"`
	Collaborators []collabJSON `json:"collaborators,omitempty"`
}

type collabJSON struct {
	UserID      string    `json:"userId"`
	Email       string    `json:"email"`
	DisplayName string    `json:"displayName"`
	Level       string    `json:"level"`
	AddedAt     time.Time `json:"addedAt"`
}

func toJSON(d meta.Document, access meta.Access, collabs []collabJSON) docJSON {
	return docJSON{ID: d.ID, Title: d.Title, OwnerID: d.OwnerID, LinkAccess: string(d.LinkAccess), Access: string(access),
		CreatedAt: d.CreatedAt, UpdatedAt: d.UpdatedAt, Collaborators: collabs}
}

func toCollabJSON(cs []meta.CollaboratorDetail) []collabJSON {
	out := make([]collabJSON, 0, len(cs))
	for _, c := range cs {
		out = append(out, collabJSON{UserID: c.UserID, Email: c.Email, DisplayName: c.DisplayName, Level: string(c.Level), AddedAt: c.AddedAt})
	}
	return out
}

type errorBody struct {
	Error string `json:"error"`
	Code  string `json:"code"`
}

func writeErr(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, errorBody{Error: msg, Code: code})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func methodNotAllowed(w http.ResponseWriter, allow string) {
	w.Header().Set("Allow", allow)
	writeErr(w, http.StatusMethodNotAllowed, "method_not_allowed", "use "+allow)
}

// readJSON decodes exactly one small JSON object. strict rejects unknown
// fields, so a client that sends {"id": "demo"} is told, not silently ignored.
func readJSON(w http.ResponseWriter, r *http.Request, dst any, strict bool) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	if strict {
		dec.DisallowUnknownFields()
	}
	if err := dec.Decode(dst); err != nil {
		var tooBig *http.MaxBytesError
		switch {
		case errors.As(err, &tooBig):
			writeErr(w, http.StatusRequestEntityTooLarge, "too_large", "request body too large")
		case strings.Contains(err.Error(), "unknown field"):
			writeErr(w, http.StatusBadRequest, "invalid_input", "unknown field: "+strings.TrimPrefix(err.Error(), "json: unknown field "))
		default:
			writeErr(w, http.StatusBadRequest, "bad_json", "request body must be a JSON object")
		}
		return false
	}
	if dec.More() {
		writeErr(w, http.StatusBadRequest, "bad_json", "request body must be a single JSON object")
		return false
	}
	return true
}
