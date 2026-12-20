package auth

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	maxBodyBytes   = 4096
	requestTimeout = 10 * time.Second
)

// HTTPConfig configures the /auth/ endpoints.
type HTTPConfig struct {
	// AllowedOrigins are the browser origins (scheme://host[:port]) that may
	// call these endpoints cross-origin. "*" is never used: the allowlist is
	// exact. Same-origin pages need no entry.
	AllowedOrigins []string
	// TrustProxyHops is how many reverse proxies sit in front of this server
	// (Render's router = 1). It decides which X-Forwarded-For entry is the real
	// client address. 0 means "trust nobody": use the TCP peer address.
	TrustProxyHops int
}

// Handler serves everything under /auth/. Mount it with mux.Handle("/auth/", h).
type Handler struct {
	svc     *Service
	cfg     HTTPConfig
	origins map[string]bool
}

func NewHandler(svc *Service, cfg HTTPConfig) *Handler {
	o := make(map[string]bool, len(cfg.AllowedOrigins))
	for _, v := range cfg.AllowedOrigins {
		o[strings.TrimRight(strings.TrimSpace(v), "/")] = true
	}
	return &Handler{svc: svc, cfg: cfg, origins: o}
}

// OriginAllowed reports whether a browser Origin header value is on the
// allowlist. The WebSocket upgrade uses it too (ws.WithAllowedOrigins).
func (h *Handler) OriginAllowed(origin string) bool { return h.origins[origin] }

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.cors(w, r)
	// Responses carry credentials: nothing may cache them.
	w.Header().Set("Cache-Control", "no-store")

	if r.Method == http.MethodOptions { // CORS preflight
		w.WriteHeader(http.StatusNoContent)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	r = r.WithContext(ctx)

	switch r.URL.Path {
	case "/auth/register":
		h.post(w, r, h.register)
	case "/auth/login":
		h.post(w, r, h.login)
	case "/auth/guest":
		h.post(w, r, h.guest)
	case "/auth/refresh":
		h.post(w, r, h.refresh)
	case "/auth/logout":
		h.post(w, r, h.logout)
	case "/auth/ws-ticket":
		h.post(w, r, h.wsTicket)
	case "/auth/me":
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			writeJSON(w, http.StatusMethodNotAllowed, errBody("method_not_allowed", "use GET"))
			return
		}
		h.me(w, r)
	default:
		writeJSON(w, http.StatusNotFound, errBody("not_found", "no such endpoint"))
	}
}

func (h *Handler) post(w http.ResponseWriter, r *http.Request, fn http.HandlerFunc) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeJSON(w, http.StatusMethodNotAllowed, errBody("method_not_allowed", "use POST"))
		return
	}
	fn(w, r)
}

// cors answers browsers' cross-origin rules. The page and this API are
// different "origins" when the frontend is hosted elsewhere (Vercel, Netlify),
// and a browser will not let the page read our responses unless we say so.
//
// No Access-Control-Allow-Credentials: we use Authorization headers and JSON
// bodies, never cookies, so a malicious site cannot ride on the visitor's
// cookies (there are none), which is also why these endpoints need no CSRF token.
func (h *Handler) cors(w http.ResponseWriter, r *http.Request) { setCORS(w, r, h.origins) }

func setCORS(w http.ResponseWriter, r *http.Request, allowed map[string]bool) {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return
	}
	w.Header().Add("Vary", "Origin")
	if !allowed[origin] {
		return // no CORS headers: the browser blocks the page from reading the reply
	}
	hd := w.Header()
	hd.Set("Access-Control-Allow-Origin", origin)
	hd.Set("Access-Control-Allow-Headers", "Authorization, Content-Type")
	hd.Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
	hd.Set("Access-Control-Max-Age", "600")
}

// CORS wraps any handler with the same exact-origin policy as /auth/*, and
// answers preflight requests itself. Used for the document API.
func CORS(origins []string, next http.Handler) http.Handler {
	allowed := make(map[string]bool, len(origins))
	for _, o := range origins {
		allowed[strings.TrimRight(strings.TrimSpace(o), "/")] = true
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		setCORS(w, r, allowed)
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// ---- endpoints ---------------------------------------------------------------

func (h *Handler) register(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Email       string `json:"email"`
		DisplayName string `json:"displayName"`
		Password    string `json:"password"`
	}
	if !readJSON(w, r, &in) {
		return
	}
	t, err := h.svc.Register(r.Context(), in.Email, in.DisplayName, in.Password, h.clientIP(r))
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, t)
}

func (h *Handler) login(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Email    string `json:"email"`
		Password string `json:"password"`
	}
	if !readJSON(w, r, &in) {
		return
	}
	t, err := h.svc.Login(r.Context(), in.Email, in.Password, h.clientIP(r))
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, t)
}

func (h *Handler) guest(w http.ResponseWriter, r *http.Request) {
	t, err := h.svc.Guest(r.Context(), h.clientIP(r))
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, t)
}

func (h *Handler) refresh(w http.ResponseWriter, r *http.Request) {
	var in struct {
		RefreshToken string `json:"refreshToken"`
	}
	if !readJSON(w, r, &in) {
		return
	}
	t, err := h.svc.Refresh(r.Context(), in.RefreshToken)
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, t)
}

func (h *Handler) logout(w http.ResponseWriter, r *http.Request) {
	var in struct {
		RefreshToken string `json:"refreshToken"`
	}
	if !readJSON(w, r, &in) {
		return
	}
	if err := h.svc.Logout(r.Context(), in.RefreshToken); err != nil {
		h.fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) wsTicket(w http.ResponseWriter, r *http.Request) {
	id, err := h.svc.VerifyAccess(BearerToken(r))
	if err != nil {
		h.fail(w, err)
		return
	}
	t, err := h.svc.IssueTicket(r.Context(), id)
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ticket": t, "expiresIn": int(h.svc.cfg.TicketTTL.Seconds())})
}

func (h *Handler) me(w http.ResponseWriter, r *http.Request) {
	id, err := h.svc.VerifyAccess(BearerToken(r))
	if err != nil {
		h.fail(w, err)
		return
	}
	u, err := h.svc.Me(r.Context(), id)
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, u)
}

// ---- helpers -----------------------------------------------------------------

// BearerToken extracts the token from "Authorization: Bearer <token>", or "".
func BearerToken(r *http.Request) string {
	const prefix = "bearer "
	v := r.Header.Get("Authorization")
	if len(v) > len(prefix) && strings.EqualFold(v[:len(prefix)], prefix) {
		return strings.TrimSpace(v[len(prefix):])
	}
	return ""
}

// ClientIP is exported so the WebSocket layer can log the same address.
func (h *Handler) clientIP(r *http.Request) string { return ClientIP(r, h.cfg.TrustProxyHops) }

// ClientIP returns the caller's address. X-Forwarded-For is a list that every
// proxy APPENDS to, and the client can put anything at the start, so the only
// entries worth trusting are the ones added by proxies WE operate: counting
// `hops` entries from the RIGHT end gives the address our outermost proxy saw.
func ClientIP(r *http.Request, hops int) string {
	if hops > 0 {
		parts := strings.Split(r.Header.Get("X-Forwarded-For"), ",")
		if i := len(parts) - hops; i >= 0 && len(parts) >= hops {
			if ip := strings.TrimSpace(parts[i]); ip != "" {
				return ip
			}
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// readJSON decodes exactly one small JSON object. It writes the error response
// itself and returns false on failure.
func readJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeJSON(w, http.StatusRequestEntityTooLarge, errBody("too_large", "request body too large"))
		} else {
			writeJSON(w, http.StatusBadRequest, errBody("bad_json", "request body must be a JSON object"))
		}
		return false
	}
	if dec.More() { // trailing garbage after the object
		writeJSON(w, http.StatusBadRequest, errBody("bad_json", "request body must be a single JSON object"))
		return false
	}
	return true
}

type errorBody struct {
	Error string `json:"error"`
	Code  string `json:"code"`
}

func errBody(code, msg string) errorBody { return errorBody{Error: msg, Code: code} }

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

// fail maps service errors to HTTP statuses. Internal errors are logged here
// and NEVER echoed: a database error message can reveal schema and hostnames.
func (h *Handler) fail(w http.ResponseWriter, err error) {
	var rl *RateLimitedError
	switch {
	case errors.Is(err, ErrInvalidInput):
		writeJSON(w, http.StatusBadRequest, errBody("invalid_input", strings.TrimPrefix(err.Error(), "auth: invalid input: ")))
	case errors.Is(err, ErrEmailTaken):
		writeJSON(w, http.StatusConflict, errBody("email_taken", "that email is already registered"))
	case errors.Is(err, ErrInvalidCredentials):
		writeJSON(w, http.StatusUnauthorized, errBody("invalid_credentials", "invalid email or password"))
	case errors.Is(err, ErrInvalidToken):
		w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
		writeJSON(w, http.StatusUnauthorized, errBody("invalid_token", "invalid or expired token"))
	case errors.Is(err, ErrRefreshRace):
		writeJSON(w, http.StatusConflict, errBody("refresh_race", "this refresh token was just used; retry with the newest one"))
	case errors.Is(err, ErrGuestsDisabled):
		writeJSON(w, http.StatusForbidden, errBody("guests_disabled", "guest access is disabled"))
	case errors.As(err, &rl):
		secs := int((rl.RetryAfter + time.Second - 1) / time.Second)
		w.Header().Set("Retry-After", strconv.Itoa(secs))
		writeJSON(w, http.StatusTooManyRequests, errBody("rate_limited", "too many attempts, slow down"))
	case errors.Is(err, ErrBusy), errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, errBody("busy", "temporarily unavailable, retry shortly"))
	default:
		slog.Error("auth: internal error", "err", err)
		writeJSON(w, http.StatusInternalServerError, errBody("internal", "internal error"))
	}
}
