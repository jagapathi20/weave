package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jagapathi20/weave/meta"
)

type httpHarness struct {
	*harness
	ts *httptest.Server
	h  *Handler
}

func newHTTPHarness(t *testing.T, cfg HTTPConfig, mutate ...func(*Config)) *httpHarness {
	t.Helper()
	hh := &httpHarness{harness: newHarness(t, mutate...)}
	hh.h = NewHandler(hh.svc, cfg)
	mux := http.NewServeMux()
	mux.Handle("/auth/", hh.h)
	hh.ts = httptest.NewServer(mux)
	t.Cleanup(hh.ts.Close)
	return hh
}

func (hh *httpHarness) do(t *testing.T, method, path, body string, headers ...string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, hh.ts.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, b
}

func jsonBody(v any) string { b, _ := json.Marshal(v); return string(b) }

func decodeTokens(t *testing.T, b []byte) Tokens {
	t.Helper()
	var tk Tokens
	if err := json.Unmarshal(b, &tk); err != nil {
		t.Fatalf("bad JSON %q: %v", b, err)
	}
	return tk
}

func errCode(t *testing.T, b []byte) string {
	t.Helper()
	var e errorBody
	if err := json.Unmarshal(b, &e); err != nil {
		t.Fatalf("bad error JSON %q: %v", b, err)
	}
	return e.Code
}

func TestHTTPFullFlow(t *testing.T) {
	hh := newHTTPHarness(t, HTTPConfig{})
	creds := jsonBody(map[string]string{"email": "ada@example.com", "password": goodPW, "displayName": "Ada"})

	resp, body := hh.do(t, "POST", "/auth/register", creds)
	if resp.StatusCode != 201 || resp.Header.Get("Content-Type") != "application/json" || resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("register: %d %v %s", resp.StatusCode, resp.Header, body)
	}
	reg := decodeTokens(t, body)
	if reg.User == nil || reg.User.DisplayName != "Ada" || reg.AccessToken == "" || reg.RefreshToken == "" {
		t.Fatalf("register body: %s", body)
	}
	if strings.Contains(string(body), "assword") {
		t.Fatalf("the response mentions a password: %s", body)
	}

	resp, body = hh.do(t, "POST", "/auth/login", creds)
	if resp.StatusCode != 200 {
		t.Fatalf("login: %d %s", resp.StatusCode, body)
	}
	login := decodeTokens(t, body)

	resp, body = hh.do(t, "GET", "/auth/me", "", "Authorization", "Bearer "+login.AccessToken)
	var me UserInfo
	json.Unmarshal(body, &me)
	if resp.StatusCode != 200 || me.Email != "ada@example.com" || me.ID != reg.User.ID {
		t.Fatalf("me: %d %s", resp.StatusCode, body)
	}

	resp, body = hh.do(t, "POST", "/auth/ws-ticket", "", "Authorization", "bearer "+login.AccessToken) // scheme is case-insensitive
	var tkt struct {
		Ticket    string `json:"ticket"`
		ExpiresIn int    `json:"expiresIn"`
	}
	json.Unmarshal(body, &tkt)
	if resp.StatusCode != 200 || len(tkt.Ticket) != 43 || tkt.ExpiresIn != 30 {
		t.Fatalf("ws-ticket: %d %s", resp.StatusCode, body)
	}
	if id, err := hh.svc.RedeemTicket(ctx, tkt.Ticket); err != nil || id.UserID != reg.User.ID {
		t.Fatalf("the issued ticket does not redeem: %+v %v", id, err)
	}

	resp, body = hh.do(t, "POST", "/auth/refresh", jsonBody(map[string]string{"refreshToken": login.RefreshToken}))
	if resp.StatusCode != 200 {
		t.Fatalf("refresh: %d %s", resp.StatusCode, body)
	}
	ref := decodeTokens(t, body)
	if ref.User != nil || ref.RefreshToken == login.RefreshToken {
		t.Fatalf("refresh body: %s", body)
	}

	resp, _ = hh.do(t, "POST", "/auth/logout", jsonBody(map[string]string{"refreshToken": ref.RefreshToken}))
	if resp.StatusCode != 204 {
		t.Fatalf("logout: %d", resp.StatusCode)
	}
	hh.clock.Advance(DefaultReuseGrace + time.Second)
	resp, body = hh.do(t, "POST", "/auth/refresh", jsonBody(map[string]string{"refreshToken": ref.RefreshToken}))
	if resp.StatusCode != 401 || errCode(t, body) != "invalid_token" {
		t.Fatalf("refresh after logout: %d %s", resp.StatusCode, body)
	}
}

func TestHTTPErrorMapping(t *testing.T) {
	hh := newHTTPHarness(t, HTTPConfig{})
	hh.register(t, "ada@example.com")
	creds := func(e, p string) string { return jsonBody(map[string]string{"email": e, "password": p}) }

	cases := []struct {
		name, method, path, body string
		hdr                      []string
		status                   int
		code                     string
	}{
		{"wrong password", "POST", "/auth/login", creds("ada@example.com", "wrong-password"), nil, 401, "invalid_credentials"},
		{"unknown user (same answer)", "POST", "/auth/login", creds("who@example.com", "wrong-password"), nil, 401, "invalid_credentials"},
		{"duplicate email", "POST", "/auth/register", creds("ADA@example.com", goodPW), nil, 409, "email_taken"},
		{"weak password", "POST", "/auth/register", creds("new@example.com", "short"), nil, 400, "invalid_input"},
		{"bad email", "POST", "/auth/register", creds("nope", goodPW), nil, 400, "invalid_input"},
		{"not JSON", "POST", "/auth/login", "email=a&password=b", nil, 400, "bad_json"},
		{"empty body", "POST", "/auth/login", "", nil, 400, "bad_json"},
		{"JSON array", "POST", "/auth/login", `["a"]`, nil, 400, "bad_json"},
		{"two objects", "POST", "/auth/login", creds("a@b.co", "x") + creds("a@b.co", "x"), nil, 400, "bad_json"},
		{"oversized body", "POST", "/auth/login", `{"email":"` + strings.Repeat("a", 5000) + `"}`, nil, 413, "too_large"},
		{"garbage refresh token", "POST", "/auth/refresh", jsonBody(map[string]string{"refreshToken": "nope"}), nil, 401, "invalid_token"},
		{"me without a token", "GET", "/auth/me", "", nil, 401, "invalid_token"},
		{"me with a garbage token", "GET", "/auth/me", "", []string{"Authorization", "Bearer abc.def.ghi"}, 401, "invalid_token"},
		{"me with Basic auth", "GET", "/auth/me", "", []string{"Authorization", "Basic YTpi"}, 401, "invalid_token"},
		{"ticket without a token", "POST", "/auth/ws-ticket", "", nil, 401, "invalid_token"},
		{"GET on a POST endpoint", "GET", "/auth/login", "", nil, 405, "method_not_allowed"},
		{"POST on /me", "POST", "/auth/me", "", nil, 405, "method_not_allowed"},
		{"unknown path", "POST", "/auth/admin", "", nil, 404, "not_found"},
	}
	for _, c := range cases {
		resp, body := hh.do(t, c.method, c.path, c.body, c.hdr...)
		if resp.StatusCode != c.status || errCode(t, body) != c.code {
			t.Errorf("%s: %d %s, want %d %s", c.name, resp.StatusCode, body, c.status, c.code)
		}
		if c.status == 401 && c.code == "invalid_token" && !strings.HasPrefix(resp.Header.Get("WWW-Authenticate"), "Bearer") {
			t.Errorf("%s: 401 without a WWW-Authenticate header", c.name)
		}
		if c.status == 405 && resp.Header.Get("Allow") == "" {
			t.Errorf("%s: 405 without an Allow header", c.name)
		}
	}
}

func TestHTTPRefreshRaceIs409(t *testing.T) {
	hh := newHTTPHarness(t, HTTPConfig{})
	tk := hh.register(t, "ada@example.com")
	body := jsonBody(map[string]string{"refreshToken": tk.RefreshToken})
	if resp, _ := hh.do(t, "POST", "/auth/refresh", body); resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode)
	}
	resp, b := hh.do(t, "POST", "/auth/refresh", body)
	if resp.StatusCode != 409 || errCode(t, b) != "refresh_race" {
		t.Fatalf("%d %s", resp.StatusCode, b)
	}
}

func TestHTTPRateLimitHasRetryAfter(t *testing.T) {
	hh := newHTTPHarness(t, HTTPConfig{})
	creds := jsonBody(map[string]string{"email": "ada@example.com", "password": "wrong-password"})
	for i := 0; i < loginPairLimit; i++ {
		hh.do(t, "POST", "/auth/login", creds)
	}
	resp, body := hh.do(t, "POST", "/auth/login", creds)
	secs, err := strconv.Atoi(resp.Header.Get("Retry-After"))
	if resp.StatusCode != 429 || errCode(t, body) != "rate_limited" || err != nil || secs <= 0 || secs > int(loginWindow.Seconds()) {
		t.Fatalf("%d %s Retry-After=%q", resp.StatusCode, body, resp.Header.Get("Retry-After"))
	}
}

func TestHTTPGuest(t *testing.T) {
	hh := newHTTPHarness(t, HTTPConfig{})
	resp, body := hh.do(t, "POST", "/auth/guest", "")
	tk := decodeTokens(t, body)
	if resp.StatusCode != 201 || tk.User == nil || !tk.User.IsGuest {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	off := newHTTPHarness(t, HTTPConfig{}, func(c *Config) { c.AllowGuest = false })
	resp, body = off.do(t, "POST", "/auth/guest", "")
	if resp.StatusCode != 403 || errCode(t, body) != "guests_disabled" {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
}

// Internal errors must never reach the client: a database message can reveal
// hostnames, table names, or query text.
type exploding struct{ *MemoryStore }

func (exploding) LoginRecordByEmail(context.Context, string) (meta.LoginRecord, error) {
	return meta.LoginRecord{}, errors.New("pq: connection to db-prod-7.internal:5432 refused")
}

func TestHTTPInternalErrorsAreNotLeaked(t *testing.T) {
	hh := newHTTPHarness(t, HTTPConfig{})
	svc, _ := NewService(exploding{hh.store}, hh.tickets, hh.limits, Config{Keys: []Key{mustKey(t, secretA)}, Hasher: testHasher(), Now: hh.clock.Now, Logf: hh.logs.logf})
	srv := httptest.NewServer(NewHandler(svc, HTTPConfig{}))
	defer srv.Close()
	resp, err := http.Post(srv.URL+"/auth/login", "application/json", strings.NewReader(`{"email":"a@b.co","password":"x"}`))
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 500 || strings.Contains(string(b), "db-prod") || strings.Contains(string(b), "5432") || errCode(t, b) != "internal" {
		t.Fatalf("%d %s", resp.StatusCode, b)
	}
}

func TestHTTPBusyIs503(t *testing.T) {
	hasher := NewHasherWithParams(8, 1, 1, 1)
	hh := newHTTPHarness(t, HTTPConfig{}, func(c *Config) { c.Hasher = hasher })
	hasher.sem <- struct{}{}
	defer func() { <-hasher.sem }()
	ctx2, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx2, "POST", hh.ts.URL+"/auth/login", strings.NewReader(`{"email":"a@b.co","password":"x"}`))
	if resp, err := http.DefaultClient.Do(req); err == nil { // either the server answers 503 first, or our own client gives up
		defer resp.Body.Close()
		if resp.StatusCode != 503 || resp.Header.Get("Retry-After") == "" {
			t.Fatalf("status %d", resp.StatusCode)
		}
	}
}

// ---- CORS -------------------------------------------------------------------

func TestCORS(t *testing.T) {
	hh := newHTTPHarness(t, HTTPConfig{AllowedOrigins: []string{"https://weave.example.app", "http://localhost:5173/"}})
	creds := jsonBody(map[string]string{"email": "who@example.com", "password": "wrong-password"})

	t.Run("allowed origin gets exact-origin headers, never *", func(t *testing.T) {
		for _, o := range []string{"https://weave.example.app", "http://localhost:5173"} {
			resp, _ := hh.do(t, "POST", "/auth/login", creds, "Origin", o)
			if got := resp.Header.Get("Access-Control-Allow-Origin"); got != o {
				t.Errorf("ACAO for %s = %q", o, got)
			}
			if !strings.Contains(resp.Header.Get("Vary"), "Origin") {
				t.Error("missing Vary: Origin (a shared cache could serve one origin's headers to another)")
			}
			if resp.Header.Get("Access-Control-Allow-Credentials") != "" {
				t.Error("credentials must not be allowed: we use bearer tokens, not cookies")
			}
		}
	})
	t.Run("preflight", func(t *testing.T) {
		resp, body := hh.do(t, "OPTIONS", "/auth/login", "", "Origin", "https://weave.example.app",
			"Access-Control-Request-Method", "POST", "Access-Control-Request-Headers", "authorization,content-type")
		h := resp.Header
		if resp.StatusCode != 204 || len(body) != 0 || h.Get("Access-Control-Allow-Origin") != "https://weave.example.app" ||
			!strings.Contains(h.Get("Access-Control-Allow-Headers"), "Authorization") || !strings.Contains(h.Get("Access-Control-Allow-Methods"), "POST") {
			t.Fatalf("preflight: %d %v", resp.StatusCode, h)
		}
	})
	t.Run("a disallowed origin gets no CORS headers (the browser blocks the page)", func(t *testing.T) {
		for _, o := range []string{"https://evil.example", "https://weave.example.app.evil.com", "http://weave.example.app", "null"} {
			resp, _ := hh.do(t, "POST", "/auth/login", creds, "Origin", o)
			if resp.Header.Get("Access-Control-Allow-Origin") != "" {
				t.Errorf("origin %q was allowed", o)
			}
			resp, _ = hh.do(t, "OPTIONS", "/auth/login", "", "Origin", o)
			if resp.Header.Get("Access-Control-Allow-Origin") != "" {
				t.Errorf("preflight for %q was allowed", o)
			}
		}
	})
	t.Run("no Origin header: nothing added", func(t *testing.T) {
		resp, _ := hh.do(t, "POST", "/auth/login", creds)
		if resp.Header.Get("Access-Control-Allow-Origin") != "" {
			t.Error("ACAO without an Origin")
		}
	})
}

func TestOriginAllowed(t *testing.T) {
	h := NewHandler(nil, HTTPConfig{AllowedOrigins: []string{" https://a.example/ ", "http://b.example:3000"}})
	for o, want := range map[string]bool{"https://a.example": true, "http://b.example:3000": true, "https://a.example/": false, "http://b.example": false, "": false} {
		if got := h.OriginAllowed(o); got != want {
			t.Errorf("OriginAllowed(%q) = %v", o, got)
		}
	}
}

// ---- client address ---------------------------------------------------------

func TestClientIP(t *testing.T) {
	req := func(remote string, xff ...string) *http.Request {
		r := httptest.NewRequest("GET", "/", nil)
		r.RemoteAddr = remote
		for _, v := range xff {
			r.Header.Add("X-Forwarded-For", v)
		}
		return r
	}
	cases := []struct {
		name string
		r    *http.Request
		hops int
		want string
	}{
		{"no proxy: peer address", req("203.0.113.5:4000"), 0, "203.0.113.5"},
		{"no proxy: a forged header is ignored", req("203.0.113.5:4000", "1.2.3.4"), 0, "203.0.113.5"},
		{"one proxy: the entry it appended", req("10.0.0.1:80", "198.51.100.7"), 1, "198.51.100.7"},
		{"one proxy: client-supplied junk on the left is ignored", req("10.0.0.1:80", "6.6.6.6, 198.51.100.7"), 1, "198.51.100.7"},
		{"two proxies", req("10.0.0.1:80", "6.6.6.6, 198.51.100.7, 10.0.0.9"), 2, "198.51.100.7"},
		{"fewer entries than proxies: fall back to the peer", req("10.0.0.1:80", "198.51.100.7"), 2, "10.0.0.1"},
		{"proxy configured but no header: the peer", req("10.0.0.1:80"), 1, "10.0.0.1"},
		{"spaces", req("10.0.0.1:80", " 198.51.100.7 "), 1, "198.51.100.7"},
		{"peer without a port", req("10.0.0.1"), 0, "10.0.0.1"},
	}
	for _, c := range cases {
		if got := ClientIP(c.r, c.hops); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}

func TestBearerToken(t *testing.T) {
	for h, want := range map[string]string{"Bearer abc": "abc", "bearer abc": "abc", "BEARER  abc ": "abc", "Bearer": "", "Bearer ": "", "Basic abc": "", "abc": "", "": ""} {
		r := httptest.NewRequest("GET", "/", bytes.NewReader(nil))
		if h != "" {
			r.Header.Set("Authorization", h)
		}
		if got := BearerToken(r); got != want {
			t.Errorf("BearerToken(%q) = %q, want %q", h, got, want)
		}
	}
}
