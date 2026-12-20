package ws

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gorilla/websocket"

	"github.com/jagapathi20/weave/auth"
	"github.com/jagapathi20/weave/meta"
	"github.com/jagapathi20/weave/ownership"
	"github.com/jagapathi20/weave/perms"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

// Server glues the HubManager to an http.Handler. It's separate from Hub
// itself so Hub stays free of anything HTTP-specific.
type Server struct {
	hubs     *HubManager
	auth     Authenticator // nil => no authentication (every valid doc id is open)
	upgrader websocket.Upgrader

	authz     Authorizer    // nil => authenticated users may use any document
	router    *perms.Router // delivers "access may have changed" events to open connections
	permRetry time.Duration // how soon to re-ask after a failed permission check
}

// ServerOption configures optional behaviour; with none, the server behaves
// exactly as before authentication existed.
type ServerOption func(*Server)

// WithAuth requires every connection to authenticate: with a single-use
// ?ticket=, or an "Authorization: Bearer" access token (for non-browser clients).
func WithAuth(a Authenticator) ServerOption { return func(s *Server) { s.auth = a } }

// WithAuthorizer enforces per-document permissions: a user with no access gets
// a 404 before the upgrade, a read-only user's edits are rejected, and a
// permission change (announced through router) is applied to open connections
// immediately. It requires WithAuth: permissions are about an identity.
func WithAuthorizer(a Authorizer, router *perms.Router) ServerOption {
	return func(s *Server) { s.authz, s.router = a, router }
}

// WithPermRetry sets how soon a connection re-asks the Authorizer after a
// failed check (default 3s). Tests shorten it.
func WithPermRetry(d time.Duration) ServerOption { return func(s *Server) { s.permRetry = d } }

// WithAllowedOrigins restricts which browser origins may open a WebSocket.
// Requests with no Origin header (non-browser clients) and same-host requests
// are always allowed. With an empty list every origin is allowed (the old behaviour).
//
// Our auth does not use cookies, so a hostile page cannot ride on a visitor's
// session anyway; this is defence in depth, and keeps random sites from using
// your server's capacity.
func WithAllowedOrigins(origins []string) ServerOption {
	return func(s *Server) {
		allowed := make(map[string]bool, len(origins))
		for _, o := range origins {
			allowed[strings.TrimRight(strings.TrimSpace(o), "/")] = true
		}
		if len(allowed) == 0 {
			return
		}
		s.upgrader.CheckOrigin = func(r *http.Request) bool {
			origin := r.Header.Get("Origin")
			if origin == "" || allowed[origin] {
				return true
			}
			u, err := url.Parse(origin)
			return err == nil && strings.EqualFold(u.Host, r.Host) // same-origin
		}
	}
}

func NewServer(hubs *HubManager, opts ...ServerOption) *Server {
	s := &Server{hubs: hubs, upgrader: upgrader}
	for _, o := range opts {
		o(s)
	}
	if s.authz != nil && (s.auth == nil || s.router == nil) {
		// Misconfiguration, caught at startup rather than as a nil dereference per request.
		panic("ws: WithAuthorizer requires WithAuth and a non-nil perms.Router")
	}
	return s
}

// authenticate identifies the caller BEFORE the upgrade and before any hub or
// ownership lease is touched, so an unauthenticated caller cannot make this
// server create documents or contend for leases. On failure it writes the HTTP
// error itself and returns false.
//
// 401 is "we don't know who you are". 403 ("we know you, and no") belongs to
// authorization (Stage 4h): it needs the document's permissions.
func (s *Server) authenticate(w http.ResponseWriter, r *http.Request) (auth.Identity, string) {
	var id auth.Identity
	var err error
	if ticket := r.URL.Query().Get("ticket"); ticket != "" {
		id, err = s.auth.RedeemTicket(r.Context(), ticket)
	} else if token := auth.BearerToken(r); token != "" {
		id, err = s.auth.VerifyAccess(token)
	} else {
		err = auth.ErrInvalidToken
	}
	switch {
	case err == nil:
		return id, ""
	case errors.Is(err, auth.ErrInvalidToken):
		w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
		http.Error(w, "authentication required: missing, invalid, expired or already-used credentials", http.StatusUnauthorized)
		return auth.Identity{}, "unauthorized"
	default: // the ticket store (Redis) is unreachable: not the caller's fault
		warnLimited(slog.Default(), "auth_unavailable", "authentication unavailable", "err", err)
		http.Error(w, "temporarily unavailable, retry shortly", http.StatusServiceUnavailable)
		return auth.Identity{}, "unavailable"
	}
}

// newSiteID returns a random, globally unique-for-practical-purposes site id.
//
// CRDT element IDs are {Counter, SiteID}. If two replicas ever share a
// SiteID they can mint the same ID for different characters, and the
// document is silently corrupted. The previous scheme ("site-1", "site-2"...
// from an in-memory counter) restarted at 1 on every process restart and
// would collide across server instances. 64 random bits make an accidental
// collision astronomically unlikely, with no coordination between instances.
func newSiteID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "site-" + hex.EncodeToString(b[:]), nil
}

// ServeWS handles GET /ws?doc=<id> with a WebSocket upgrade.
//
// Everything that can fail with a plain HTTP error (bad request, over
// capacity) is checked BEFORE Upgrade: after a successful upgrade the
// connection is no longer HTTP and http.Error can't be used.
//
// A document owned by ANOTHER instance is different: browsers cannot read the
// status or headers of a failed WebSocket handshake, so an HTTP redirect would
// be invisible to a JavaScript client. Instead the upgrade succeeds, the client
// receives a "redirect" message naming the owner, and the connection is
// closed with code CloseRedirect (4307). The upgrade response also sets a
// "weave_instance" cookie so a load balancer can send the retry to that instance.
func (s *Server) ServeWS(w http.ResponseWriter, r *http.Request) {
	// Every return path sets outcome; it is counted once, here. The default
	// covers any path that forgets to set it.
	outcome := "internal_error"
	defer func() { s.hubs.metrics.Connections.WithLabelValues(outcome).Inc() }()

	if !websocket.IsWebSocketUpgrade(r) {
		outcome = "bad_request"
		http.Error(w, "expected a WebSocket upgrade request", http.StatusBadRequest)
		return
	}

	docID := r.URL.Query().Get("doc")
	if !ValidDocID(docID) {
		outcome = "bad_request"
		http.Error(w, "missing or invalid 'doc' query parameter (1-64 chars: letters, digits, - _)", http.StatusBadRequest)
		return
	}

	// Authenticate after the cheap request checks (a malformed request must not
	// burn a single-use ticket) but before Get (see authenticate).
	var ident auth.Identity
	if s.auth != nil {
		var failed string
		if ident, failed = s.authenticate(w, r); failed != "" {
			outcome = failed
			return
		}
	}

	// Authorize, still before any hub or lease exists. Order matters:
	//   1. Watch FIRST, so a permission change from now on produces an event;
	//   2. THEN read the permission, which sees every change made before step 1.
	// Reading first and watching second would lose a change made in between.
	var watch *perms.Watch
	var access meta.Access
	watchHandedOff := false
	if s.authz != nil {
		watch = s.router.Watch(docID, ident.UserID)
		defer func() {
			if !watchHandedOff { // every early return below: nobody else will stop it
				watch.Stop()
			}
		}()
		actx, cancel := context.WithTimeout(r.Context(), permCheckTimeout)
		ac, err := s.authz.AccessFor(actx, docID, ident.UserID)
		cancel()
		switch {
		case err == nil && ac.CanRead():
			access = ac
		case err == nil || errors.Is(err, meta.ErrNotFound):
			// "No such document" and "not yours" get the SAME answer, so the
			// response does not confirm that a document exists.
			outcome = "not_found"
			http.Error(w, "document not found", http.StatusNotFound)
			return
		default:
			outcome = "unavailable"
			warnLimited(slog.Default(), "authz_unavailable", "authorization unavailable", "doc", docID, "err", err)
			http.Error(w, "temporarily unavailable, retry shortly", http.StatusServiceUnavailable)
			return
		}
	}

	hub, err := s.hubs.Get(docID)
	var notOwner *NotOwnerError
	switch {
	case err == nil:
	case errors.As(err, &notOwner):
		// handled after the upgrade, below
	case errors.Is(err, ErrTooManyDocuments):
		outcome = "at_capacity"
		http.Error(w, "server is at document capacity", http.StatusServiceUnavailable)
		return
	case errors.Is(err, ErrShuttingDown), errors.Is(err, ErrDraining):
		outcome = "draining"
		slog.Debug("refusing document while draining", "doc", docID)
		http.Error(w, "temporarily unavailable, retry shortly", http.StatusServiceUnavailable)
		return
	case errors.Is(err, ErrOwnershipUnavailable):
		outcome = "unavailable"
		warnLimited(slog.Default(), "ownership_unavailable", "refusing document: ownership unavailable", "doc", docID, "err", err)
		http.Error(w, "temporarily unavailable, retry shortly", http.StatusServiceUnavailable)
		return
	default:
		outcome = "bad_request"
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}

	siteID, err := newSiteID()
	if err != nil {
		slog.Error("generate site id", "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	var upgradeHeader http.Header
	if notOwner != nil {
		upgradeHeader = http.Header{"Set-Cookie": {instanceCookie(r, notOwner.Owner.ID)}}
	}
	conn, err := s.upgrader.Upgrade(w, r, upgradeHeader)
	if err != nil {
		outcome = "bad_request" // the upgrader already answered (bad origin, bad handshake)
		slog.Debug("upgrade failed", "doc", docID, "err", err)
		return
	}

	client := NewClient(hub, conn, siteID)
	client.m = s.hubs.metrics
	client.log = client.log.With("doc", docID)
	if s.auth != nil {
		client.setAuth(s.auth, ident)
	}
	client.docID = docID
	if s.authz != nil {
		client.setAuthz(s.authz, watch, access, s.permRetry)
	}
	go client.writePump() // from here on, ONLY writePump writes to conn

	if notOwner != nil {
		outcome = "redirected"
		client.redirect(redirectTo(notOwner.Owner))
		return
	}

	// Order matters (see Stage 2):
	//  1. writePump first, so something drains client.send.
	//  2. register: blocks until the hub has registered us AND queued the snapshot.
	//  3. readPump last, so its deferred unregister can't overtake register.
	if _, err := s.hubs.Attach(docID, hub, client); err != nil {
		switch {
		case errors.As(err, &notOwner):
			outcome = "redirected"
			client.redirect(redirectTo(notOwner.Owner))
		default:
			outcome = "unavailable"
			warnLimited(client.log, "attach_failed", "could not attach client", "err", err)
			client.sendError("temporarily unavailable, please reconnect")
			client.closeSend()
		}
		return
	}
	watchHandedOff = true // readPump stops the watch when the connection ends
	outcome = "accepted"
	go client.readPump()
}

func redirectTo(o ownership.Info) RedirectPayload {
	return RedirectPayload{Instance: o.ID, URL: o.URL}
}

// instanceCookieName is what a sticky load balancer matches on to route the
// client's next connection to the owning instance.
const instanceCookieName = "weave_instance"

func instanceCookie(r *http.Request, instanceID string) string {
	c := &http.Cookie{
		Name:     instanceCookieName,
		Value:    instanceID,
		Path:     "/",
		MaxAge:   60,
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   r.TLS != nil || r.Header.Get("X-Forwarded-Proto") == "https",
	}
	return c.String()
}
