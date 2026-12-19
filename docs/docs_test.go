package docs

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jagapathi20/weave/auth"
	"github.com/jagapathi20/weave/meta"
	"github.com/jagapathi20/weave/perms"
)

var ctx = context.Background()

func randHex(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return fmt.Sprintf("%x", b)
}

// pgStore: a migrated Postgres store in a throw-away schema. These tests use
// the REAL database on purpose: the access rules are SQL, and a fake would
// only test the fake.
func pgStore(t *testing.T) *meta.Store {
	t.Helper()
	url := os.Getenv("PG_TEST_URL")
	if url == "" {
		t.Skip("set PG_TEST_URL to run the document API tests")
	}
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	schema := "t_docs_" + randHex(6)
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
	})
	s, err := meta.Open(ctx, url, meta.WithSchema(schema))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return s
}

// verifier maps made-up tokens to users.
type verifier struct {
	mu sync.Mutex
	m  map[string]string
}

func (v *verifier) VerifyAccess(tok string) (auth.Identity, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if u, ok := v.m[tok]; ok {
		return auth.Identity{UserID: u, ExpiresAt: time.Now().Add(time.Hour)}, nil
	}
	return auth.Identity{}, auth.ErrInvalidToken
}

// recorder collects every permission event the API announces.
type recorder struct {
	mu     sync.Mutex
	events []perms.Event
	fail   error
}

func (r *recorder) Notify(_ context.Context, e perms.Event) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fail != nil {
		return r.fail
	}
	r.events = append(r.events, e)
	return nil
}
func (r *recorder) Subscribe(context.Context) (<-chan perms.Event, error) { return nil, nil }
func (r *recorder) take() []perms.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.events
	r.events = nil
	return out
}

type env struct {
	store *meta.Store
	ts    *httptest.Server
	rec   *recorder
	v     *verifier
	logs  *logs
	h     *Handler
}

type logs struct {
	mu    sync.Mutex
	lines []string
}

func (l *logs) logf(f string, a ...any) {
	l.mu.Lock()
	l.lines = append(l.lines, fmt.Sprintf(f, a...))
	l.mu.Unlock()
}
func (l *logs) has(s string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, x := range l.lines {
		if strings.Contains(x, s) {
			return true
		}
	}
	return false
}

func newEnv(t *testing.T, mutate ...func(*Config)) *env {
	t.Helper()
	e := &env{store: pgStore(t), rec: &recorder{}, v: &verifier{m: map[string]string{}}, logs: &logs{}}
	cfg := Config{Store: e.store, Verifier: e.v, Notifier: e.rec, Limiter: auth.NewMemoryLimiter(nil), Logf: e.logs.logf}
	for _, m := range mutate {
		m(&cfg)
	}
	e.h = NewHandler(cfg)
	e.ts = httptest.NewServer(e.h)
	t.Cleanup(e.ts.Close)
	return e
}

type user struct {
	id, email, tok string
}

func (e *env) user(t *testing.T, name string) user {
	t.Helper()
	u, err := e.store.CreateUser(ctx, name+"@example.com", strings.ToUpper(name[:1])+name[1:])
	if err != nil {
		t.Fatal(err)
	}
	tok := "tok-" + name
	e.v.mu.Lock()
	e.v.m[tok] = u.ID
	e.v.mu.Unlock()
	return user{id: u.ID, email: u.Email, tok: tok}
}

func (e *env) guest(t *testing.T) user {
	t.Helper()
	g, err := e.store.CreateGuest(ctx, "guest-"+randHex(4)+"@guest.invalid", "Guest")
	if err != nil {
		t.Fatal(err)
	}
	tok := "tok-" + randHex(4)
	e.v.mu.Lock()
	e.v.m[tok] = g.ID
	e.v.mu.Unlock()
	return user{id: g.ID, email: g.Email, tok: tok}
}

func (e *env) do(t *testing.T, method, path, body string, u *user) (int, http.Header, []byte) {
	t.Helper()
	req, _ := http.NewRequest(method, e.ts.URL+path, strings.NewReader(body))
	if u != nil {
		req.Header.Set("Authorization", "Bearer "+u.tok)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, b
}

func code(t *testing.T, b []byte) string {
	t.Helper()
	var eb errorBody
	if err := json.Unmarshal(b, &eb); err != nil {
		t.Fatalf("not an error body: %q", b)
	}
	return eb.Code
}

// errMsg returns the DECODED message (the raw body has JSON-escaped quotes).
func errMsg(t *testing.T, b []byte) string {
	t.Helper()
	var eb errorBody
	if err := json.Unmarshal(b, &eb); err != nil {
		t.Fatalf("not an error body: %q", b)
	}
	return eb.Error
}

func (e *env) create(t *testing.T, u user, title string) docJSON {
	t.Helper()
	st, _, b := e.do(t, "POST", "/docs", fmt.Sprintf(`{"title":%q}`, title), &u)
	if st != 201 {
		t.Fatalf("create: %d %s", st, b)
	}
	var d docJSON
	json.Unmarshal(b, &d)
	return d
}

func (e *env) getDoc(t *testing.T, u user, id string) (int, docJSON) {
	t.Helper()
	st, _, b := e.do(t, "GET", "/docs/"+id, "", &u)
	var d docJSON
	if st == 200 {
		json.Unmarshal(b, &d)
	}
	return st, d
}

func (e *env) share(t *testing.T, owner user, id, email, level string) {
	t.Helper()
	st, _, b := e.do(t, "PUT", "/docs/"+id+"/collaborators", fmt.Sprintf(`{"email":%q,"level":%q}`, email, level), &owner)
	if st != 200 {
		t.Fatalf("share: %d %s", st, b)
	}
}

func (e *env) setLink(t *testing.T, owner user, id, level string) {
	t.Helper()
	st, _, b := e.do(t, "PATCH", "/docs/"+id, fmt.Sprintf(`{"linkAccess":%q}`, level), &owner)
	if st != 200 {
		t.Fatalf("set link: %d %s", st, b)
	}
}

// ---- authentication ------------------------------------------------------------

func TestEveryRouteRequiresAToken(t *testing.T) {
	e := newEnv(t)
	for _, r := range []struct{ method, path string }{
		{"POST", "/docs"}, {"GET", "/docs"}, {"GET", "/docs/x"}, {"PATCH", "/docs/x"}, {"DELETE", "/docs/x"},
		{"PUT", "/docs/x/collaborators"}, {"DELETE", "/docs/x/collaborators/y"}, {"GET", "/docs/x/nonsense"},
	} {
		st, h, b := e.do(t, r.method, r.path, `{}`, nil)
		if st != 401 || code(t, b) != "invalid_token" || !strings.HasPrefix(h.Get("WWW-Authenticate"), "Bearer") {
			t.Errorf("%s %s without a token: %d %s", r.method, r.path, st, b)
		}
	}
	bad := user{tok: "forged"}
	if st, _, _ := e.do(t, "GET", "/docs", "", &bad); st != 401 {
		t.Errorf("forged token: %d", st)
	}
}

// ---- create --------------------------------------------------------------------

func TestCreateGeneratesTheIdServerSide(t *testing.T) {
	e := newEnv(t)
	alice := e.user(t, "alice")
	d := e.create(t, alice, "  My notes  ")
	if !regexp.MustCompile(`^d-[0-9a-f]{24}$`).MatchString(d.ID) {
		t.Fatalf("id = %q, want d-<24 hex>", d.ID)
	}
	if d.Title != "My notes" || d.OwnerID != alice.id || d.LinkAccess != "none" || d.Access != "owner" {
		t.Fatalf("created = %+v", d)
	}
	if other := e.create(t, alice, ""); other.ID == d.ID {
		t.Fatal("two documents got the same id")
	}
	if got, ok := e.store.AccessFor(ctx, d.ID, alice.id); ok != nil || got != meta.AccessOwner {
		t.Fatalf("the owner row was not stored: %v %v", got, ok)
	}
}

// The client may NOT choose the id: a deleted document's snapshot still sits in
// object storage, so a reused id would open the previous owner's content.
func TestClientCannotChooseTheDocumentId(t *testing.T) {
	e := newEnv(t)
	alice := e.user(t, "alice")
	for _, body := range []string{`{"id":"demo"}`, `{"title":"x","id":"demo"}`, `{"owner":"x"}`, `{"linkAccess":"write"}`} {
		st, _, b := e.do(t, "POST", "/docs", body, &alice)
		if st != 400 || code(t, b) != "invalid_input" {
			t.Errorf("%s: %d %s, want 400 invalid_input", body, st, b)
		}
	}
	if ds, _ := e.store.ListAccessible(ctx, alice.id); len(ds) != 0 {
		t.Fatalf("%d documents were created by rejected requests", len(ds))
	}
}

func TestCreateValidation(t *testing.T) {
	e := newEnv(t)
	alice := e.user(t, "alice")
	cases := map[string]struct {
		body   string
		status int
		code   string
	}{
		"empty body":         {"", 400, "bad_json"},
		"not json":           {"title=x", 400, "bad_json"},
		"array":              {`["x"]`, 400, "bad_json"},
		"title too long":     {`{"title":"` + strings.Repeat("t", 201) + `"}`, 400, "invalid_input"},
		"two objects":        {`{} {}`, 400, "bad_json"},
		"oversized":          {`{"title":"` + strings.Repeat("t", 5000) + `"}`, 413, "too_large"},
		"empty object is ok": {`{}`, 201, ""},
	}
	for name, c := range cases {
		st, _, b := e.do(t, "POST", "/docs", c.body, &alice)
		if st != c.status || (c.code != "" && code(t, b) != c.code) {
			t.Errorf("%s: %d %s, want %d %s", name, st, b, c.status, c.code)
		}
	}
}

func TestGuestsCannotCreateDocuments(t *testing.T) {
	e := newEnv(t)
	g := e.guest(t)
	st, _, b := e.do(t, "POST", "/docs", `{}`, &g)
	if st != 403 || code(t, b) != "guest_forbidden" {
		t.Fatalf("%d %s", st, b)
	}
	if ds, _ := e.store.ListAccessible(ctx, g.id); len(ds) != 0 {
		t.Fatal("a guest owns a document")
	}
}

func TestCreateIsRateLimitedPerUser(t *testing.T) {
	e := newEnv(t)
	alice, bob := e.user(t, "alice"), e.user(t, "bob")
	for i := 0; i < createLimit; i++ {
		e.create(t, alice, "")
	}
	st, h, b := e.do(t, "POST", "/docs", `{}`, &alice)
	if st != 429 || code(t, b) != "rate_limited" || h.Get("Retry-After") == "" {
		t.Fatalf("%d %s retry-after=%q", st, b, h.Get("Retry-After"))
	}
	e.create(t, bob, "") // another user is unaffected
}

// ---- get / list ----------------------------------------------------------------

func TestGetShowsAccessAndCollaboratorsOnlyToTheOwner(t *testing.T) {
	e := newEnv(t)
	alice, bob, carol := e.user(t, "alice"), e.user(t, "bob"), e.user(t, "carol")
	d := e.create(t, alice, "Plan")
	e.share(t, alice, d.ID, bob.email, "write")

	st, got := e.getDoc(t, alice, d.ID)
	if st != 200 || got.Access != "owner" || len(got.Collaborators) != 1 || got.Collaborators[0].Email != bob.email || got.Collaborators[0].Level != "write" {
		t.Fatalf("owner view: %d %+v", st, got)
	}
	st, got = e.getDoc(t, bob, d.ID)
	if st != 200 || got.Access != "write" || len(got.Collaborators) != 0 {
		t.Fatalf("collaborator view: %d %+v: collaborators' emails are personal data and are for the owner only", st, got)
	}
	if st, _ = e.getDoc(t, carol, d.ID); st != 404 {
		t.Fatalf("stranger: %d, want 404", st)
	}
}

func TestMissingAndForbiddenAreIndistinguishable(t *testing.T) {
	e := newEnv(t)
	alice, mallory := e.user(t, "alice"), e.user(t, "mallory")
	d := e.create(t, alice, "")
	st1, _, b1 := e.do(t, "GET", "/docs/"+d.ID, "", &mallory)
	st2, _, b2 := e.do(t, "GET", "/docs/d-doesnotexist", "", &mallory)
	if st1 != 404 || st2 != 404 || string(b1) != string(b2) {
		t.Fatalf("existing-but-private: %d %s / missing: %d %s: they must be identical", st1, b1, st2, b2)
	}
	// the same holds for every mutating route: a stranger learns nothing
	for _, r := range []struct{ m, p, body string }{
		{"PATCH", "/docs/" + d.ID, `{"linkAccess":"write"}`},
		{"DELETE", "/docs/" + d.ID, ""},
		{"PUT", "/docs/" + d.ID + "/collaborators", `{"email":"alice@example.com","level":"read"}`},
		{"DELETE", "/docs/" + d.ID + "/collaborators/" + alice.id, ""},
	} {
		missing := strings.Replace(r.p, d.ID, "d-doesnotexist", 1)
		s1, _, x := e.do(t, r.m, r.p, r.body, &mallory)
		s2, _, y := e.do(t, r.m, missing, r.body, &mallory)
		if s1 != 404 || s2 != 404 || string(x) != string(y) {
			t.Errorf("%s %s: stranger got %d %s vs missing %d %s", r.m, r.p, s1, x, s2, y)
		}
	}
	if st, _ := e.getDoc(t, alice, d.ID); st != 200 {
		t.Fatal("the stranger's attempts must have changed nothing")
	}
}

func TestListShowsOwnedAndSharedButNotLinkOnly(t *testing.T) {
	e := newEnv(t)
	alice, bob := e.user(t, "alice"), e.user(t, "bob")
	owned := e.create(t, bob, "bob's own")
	shared := e.create(t, alice, "shared with bob")
	e.share(t, alice, shared.ID, bob.email, "read")
	public := e.create(t, alice, "public link")
	e.setLink(t, alice, public.ID, "write")

	st, _, b := e.do(t, "GET", "/docs", "", &bob)
	var list []docJSON
	json.Unmarshal(b, &list)
	if st != 200 || len(list) != 2 {
		t.Fatalf("%d %s: want exactly bob's own and the explicitly shared one", st, b)
	}
	got := map[string]string{}
	for _, d := range list {
		got[d.ID] = d.Access
	}
	if got[owned.ID] != "owner" || got[shared.ID] != "read" || got[public.ID] != "" {
		t.Fatalf("list = %v", got)
	}
	// but the link works by id
	if st, d := e.getDoc(t, bob, public.ID); st != 200 || d.Access != "write" {
		t.Fatalf("link-shared doc by id: %d %+v", st, d)
	}
}

func TestLinkNeverLowersAnExplicitGrant(t *testing.T) {
	e := newEnv(t)
	alice, bob := e.user(t, "alice"), e.user(t, "bob")
	d := e.create(t, alice, "")
	e.share(t, alice, d.ID, bob.email, "write")
	e.setLink(t, alice, d.ID, "read") // link grants LESS than bob's explicit write
	if _, got := e.getDoc(t, bob, d.ID); got.Access != "write" {
		t.Fatalf("access = %q: a link must only ever add power", got.Access)
	}
	e.share(t, alice, d.ID, bob.email, "read")
	e.setLink(t, alice, d.ID, "write") // link grants MORE than bob's explicit read
	if _, got := e.getDoc(t, bob, d.ID); got.Access != "write" {
		t.Fatalf("access = %q, want the link's write", got.Access)
	}
}

// ---- link sharing ---------------------------------------------------------------

func TestOnlyTheOwnerChangesLinkSharingAndItIsAnnounced(t *testing.T) {
	e := newEnv(t)
	alice, bob, carol := e.user(t, "alice"), e.user(t, "bob"), e.user(t, "carol")
	d := e.create(t, alice, "")
	e.share(t, alice, d.ID, bob.email, "write")
	e.rec.take()

	for _, level := range []string{"read", "write", "none"} {
		st, _, b := e.do(t, "PATCH", "/docs/"+d.ID, fmt.Sprintf(`{"linkAccess":%q}`, level), &alice)
		var got docJSON
		json.Unmarshal(b, &got)
		if st != 200 || got.LinkAccess != level || got.Access != "owner" {
			t.Fatalf("%s: %d %s", level, st, b)
		}
		if ev := e.rec.take(); len(ev) != 1 || ev[0] != (perms.Event{DocID: d.ID, UserID: perms.AllUsers}) {
			t.Fatalf("%s: events = %+v, want exactly one document-wide event", level, ev)
		}
	}

	// a write collaborator may edit the document but not its sharing: 403 (they know it exists)
	st, _, b := e.do(t, "PATCH", "/docs/"+d.ID, `{"linkAccess":"write"}`, &bob)
	if st != 403 || code(t, b) != "forbidden" {
		t.Fatalf("collaborator: %d %s", st, b)
	}
	if st, _, _ := e.do(t, "PATCH", "/docs/"+d.ID, `{"linkAccess":"write"}`, &carol); st != 404 {
		t.Fatalf("stranger: %d", st)
	}
	if ev := e.rec.take(); len(ev) != 0 {
		t.Fatalf("refused requests announced %+v", ev)
	}
	if _, got := e.getDoc(t, alice, d.ID); got.LinkAccess != "none" {
		t.Fatalf("link access = %q: a refused request changed it", got.LinkAccess)
	}
}

func TestPatchValidation(t *testing.T) {
	e := newEnv(t)
	alice := e.user(t, "alice")
	d := e.create(t, alice, "")
	e.rec.take()
	for name, body := range map[string]string{
		"owner":         `{"linkAccess":"owner"}`,
		"admin":         `{"linkAccess":"admin"}`,
		"empty string":  `{"linkAccess":""}`,
		"wrong case":    `{"linkAccess":"Read"}`,
		"null":          `{"linkAccess":null}`,
		"missing field": `{}`,
		"unknown field": `{"title":"x"}`,
		"number":        `{"linkAccess":1}`,
	} {
		st, _, b := e.do(t, "PATCH", "/docs/"+d.ID, body, &alice)
		if st != 400 {
			t.Errorf("%s: %d %s, want 400", name, st, b)
		}
		// the value-validation cases must explain the allowed values
		if (name == "owner" || name == "admin" || name == "empty string" || name == "wrong case") && !strings.Contains(errMsg(t, b), `"none", "read" or "write"`) {
			t.Errorf("%s: %s: the error must list the allowed values", name, b)
		}
	}
	if ev := e.rec.take(); len(ev) != 0 {
		t.Fatalf("invalid requests announced %+v", ev)
	}
}

// ---- collaborators --------------------------------------------------------------

func TestAddChangeAndRemoveCollaborators(t *testing.T) {
	e := newEnv(t)
	alice, bob := e.user(t, "alice"), e.user(t, "bob")
	d := e.create(t, alice, "")
	e.rec.take()

	st, _, b := e.do(t, "PUT", "/docs/"+d.ID+"/collaborators", `{"email":"  BOB@Example.com ","level":"read"}`, &alice)
	var list []collabJSON
	json.Unmarshal(b, &list)
	if st != 200 || len(list) != 1 || list[0].UserID != bob.id || list[0].Level != "read" {
		t.Fatalf("add: %d %s", st, b)
	}
	if ev := e.rec.take(); len(ev) != 1 || ev[0] != (perms.Event{DocID: d.ID, UserID: bob.id}) {
		t.Fatalf("add events = %+v, want one event for bob only", ev)
	}
	if _, got := e.getDoc(t, bob, d.ID); got.Access != "read" {
		t.Fatalf("bob's access = %q", got.Access)
	}

	// changing the level is the same call
	e.share(t, alice, d.ID, bob.email, "write")
	if _, got := e.getDoc(t, bob, d.ID); got.Access != "write" {
		t.Fatalf("after upgrade: %q", got.Access)
	}
	e.rec.take()

	st, _, _ = e.do(t, "DELETE", "/docs/"+d.ID+"/collaborators/"+bob.id, "", &alice)
	if st != 204 {
		t.Fatalf("remove: %d", st)
	}
	if ev := e.rec.take(); len(ev) != 1 || ev[0] != (perms.Event{DocID: d.ID, UserID: bob.id}) {
		t.Fatalf("remove events = %+v", ev)
	}
	if st, _ := e.getDoc(t, bob, d.ID); st != 404 {
		t.Fatalf("a removed collaborator can still see the document: %d", st)
	}
}

func TestCollaboratorValidationAndRefusals(t *testing.T) {
	e := newEnv(t)
	alice, bob, carol := e.user(t, "alice"), e.user(t, "bob"), e.user(t, "carol")
	d := e.create(t, alice, "")
	e.share(t, alice, d.ID, bob.email, "write")
	e.rec.take()
	put := func(u user, body string) (int, []byte) {
		st, _, b := e.do(t, "PUT", "/docs/"+d.ID+"/collaborators", body, &u)
		return st, b
	}

	if st, b := put(alice, `{"email":"nobody@example.com","level":"read"}`); st != 404 || code(t, b) != "user_not_found" {
		t.Errorf("unknown email: %d %s", st, b)
	}
	if st, b := put(alice, `{"email":"alice@example.com","level":"read"}`); st != 400 || code(t, b) != "invalid_input" || !strings.Contains(string(b), "owner already has full access") {
		t.Errorf("the owner as collaborator: %d %s (the message must say WHY, not just 'invalid input')", st, b)
	}
	for _, level := range []string{"owner", "admin", "", "READ"} {
		if st, _ := put(alice, fmt.Sprintf(`{"email":"carol@example.com","level":%q}`, level)); st != 400 {
			t.Errorf("level %q: %d, want 400", level, st)
		}
	}
	if st, _ := put(alice, `{"email":"carol@example.com"}`); st != 400 {
		t.Errorf("missing level: %d", st)
	}
	if st, b := put(bob, `{"email":"carol@example.com","level":"read"}`); st != 403 || code(t, b) != "forbidden" {
		t.Errorf("a write collaborator inviting someone: %d %s", st, b)
	}
	if st, _ := put(carol, `{"email":"carol@example.com","level":"read"}`); st != 404 {
		t.Errorf("a stranger inviting themselves: %d, want 404", st)
	}
	if st, _, b := e.do(t, "DELETE", "/docs/"+d.ID+"/collaborators/"+alice.id, "", &bob); st != 403 {
		t.Errorf("a collaborator removing the owner's access: %d %s", st, b)
	}
	if ev := e.rec.take(); len(ev) != 0 {
		t.Fatalf("refused requests announced %+v", ev)
	}
	if _, got := e.getDoc(t, alice, d.ID); len(got.Collaborators) != 1 {
		t.Fatalf("collaborators = %+v: a refused request changed them", got.Collaborators)
	}
}

func TestRemovingANonCollaboratorIs404(t *testing.T) {
	e := newEnv(t)
	alice, carol := e.user(t, "alice"), e.user(t, "carol")
	d := e.create(t, alice, "")
	e.rec.take()
	for _, target := range []string{carol.id, alice.id, "not-a-uuid", "00000000-0000-4000-8000-0000000000ff"} {
		st, _, b := e.do(t, "DELETE", "/docs/"+d.ID+"/collaborators/"+target, "", &alice)
		if st != 404 || code(t, b) != "not_a_collaborator" {
			t.Errorf("target %q: %d %s", target, st, b)
		}
	}
	if ev := e.rec.take(); len(ev) != 0 {
		t.Fatalf("nothing changed but %+v was announced", ev)
	}
}

func TestInvitesAreRateLimited(t *testing.T) {
	e := newEnv(t)
	alice := e.user(t, "alice")
	d := e.create(t, alice, "")
	for i := 0; i < inviteLimit; i++ {
		e.do(t, "PUT", "/docs/"+d.ID+"/collaborators", fmt.Sprintf(`{"email":"nobody%d@example.com","level":"read"}`, i), &alice)
	}
	st, h, b := e.do(t, "PUT", "/docs/"+d.ID+"/collaborators", `{"email":"x@example.com","level":"read"}`, &alice)
	if st != 429 || h.Get("Retry-After") == "" {
		t.Fatalf("%d %s: probing emails must be capped (even misses count)", st, b)
	}
}

// ---- delete ------------------------------------------------------------------------

func TestDeleteIsOwnerOnlyAndAnnouncedToEveryone(t *testing.T) {
	e := newEnv(t)
	alice, bob, carol := e.user(t, "alice"), e.user(t, "bob"), e.user(t, "carol")
	d := e.create(t, alice, "")
	e.share(t, alice, d.ID, bob.email, "write")
	e.rec.take()

	if st, _, _ := e.do(t, "DELETE", "/docs/"+d.ID, "", &bob); st != 403 {
		t.Fatalf("collaborator delete: %d", st)
	}
	if st, _, _ := e.do(t, "DELETE", "/docs/"+d.ID, "", &carol); st != 404 {
		t.Fatalf("stranger delete: %d", st)
	}
	if ev := e.rec.take(); len(ev) != 0 {
		t.Fatalf("refused deletes announced %+v", ev)
	}
	if st, _, _ := e.do(t, "DELETE", "/docs/"+d.ID, "", &alice); st != 204 {
		t.Fatalf("owner delete: %d", st)
	}
	if ev := e.rec.take(); len(ev) != 1 || ev[0] != (perms.Event{DocID: d.ID, UserID: perms.AllUsers}) {
		t.Fatalf("events = %+v", ev)
	}
	for _, u := range []user{alice, bob} {
		if st, _ := e.getDoc(t, u, d.ID); st != 404 {
			t.Fatalf("deleted document still visible: %d", st)
		}
	}
	if st, _, _ := e.do(t, "DELETE", "/docs/"+d.ID, "", &alice); st != 404 {
		t.Fatalf("second delete: %d", st)
	}
	if ds, _ := e.store.ListAccessible(ctx, bob.id); len(ds) != 0 {
		t.Fatalf("collaborator rows survived the delete: %+v", ds)
	}
}

// ---- robustness ----------------------------------------------------------------------

// The change is committed before it is announced, so an announcement failure
// (Redis down) must not turn a successful change into an error.
func TestNotifierFailureDoesNotFailTheRequest(t *testing.T) {
	e := newEnv(t)
	alice, bob := e.user(t, "alice"), e.user(t, "bob")
	d := e.create(t, alice, "")
	e.rec.mu.Lock()
	e.rec.fail = errors.New("redis: connection refused")
	e.rec.mu.Unlock()

	e.share(t, alice, d.ID, bob.email, "read") // t.Fatal inside if not 200
	if !e.logs.has("could not announce") {
		t.Fatal("the lost announcement must be logged")
	}
	if _, got := e.getDoc(t, bob, d.ID); got.Access != "read" {
		t.Fatal("the change itself must have been applied")
	}
}

type brokenLimiter struct{}

func (brokenLimiter) Count(context.Context, string) (int, time.Duration, error) {
	return 0, 0, errors.New("redis down")
}
func (brokenLimiter) Incr(context.Context, string, time.Duration) error {
	return errors.New("redis down")
}
func (brokenLimiter) Reset(context.Context, string) error { return errors.New("redis down") }

func TestLimiterOutageFailsOpen(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.Limiter = brokenLimiter{} })
	e.create(t, e.user(t, "alice"), "")
}

type explodingStore struct{ Store }

func (explodingStore) AccessFor(context.Context, string, string) (meta.Access, error) {
	return meta.AccessNone, errors.New("pq: connection to db-prod-7.internal:5432 refused")
}

func TestInternalErrorsAreNotLeaked(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.Store = explodingStore{c.Store} })
	alice := e.user(t, "alice")
	st, _, b := e.do(t, "GET", "/docs/anything", "", &alice)
	if st != 500 || strings.Contains(string(b), "db-prod") || strings.Contains(string(b), "5432") || code(t, b) != "internal" {
		t.Fatalf("%d %s", st, b)
	}
	if !e.logs.has("db-prod-7") {
		t.Fatal("the real error must still be logged for the operator")
	}
}

func TestRoutingAndMethods(t *testing.T) {
	e := newEnv(t)
	alice := e.user(t, "alice")
	for _, c := range []struct {
		m, p   string
		status int
		allow  string
	}{
		{"PUT", "/docs", 405, "GET, POST"},
		{"POST", "/docs/x", 405, "GET, PATCH, DELETE"},
		{"GET", "/docs/x/collaborators", 405, "PUT"},
		{"POST", "/docs/x/collaborators/y", 405, "DELETE"},
		{"GET", "/docs/x/other", 404, ""},
		{"GET", "/docs/x/collaborators/y/z", 404, ""},
		{"GET", "/elsewhere", 404, ""},
	} {
		st, h, _ := e.do(t, c.m, c.p, `{}`, &alice)
		if st != c.status || h.Get("Allow") != c.allow {
			t.Errorf("%s %s: %d Allow=%q, want %d %q", c.m, c.p, st, h.Get("Allow"), c.status, c.allow)
		}
	}
}

func TestCORSWrapperAnswersPreflightBeforeAuthentication(t *testing.T) {
	e := newEnv(t)
	srv := httptest.NewServer(auth.CORS([]string{"https://app.example"}, e.h))
	defer srv.Close()

	req, _ := http.NewRequest("OPTIONS", srv.URL+"/docs/x", nil) // no token: browsers never send one on a preflight
	req.Header.Set("Origin", "https://app.example")
	req.Header.Set("Access-Control-Request-Method", "PATCH")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 204 || resp.Header.Get("Access-Control-Allow-Origin") != "https://app.example" ||
		!strings.Contains(resp.Header.Get("Access-Control-Allow-Methods"), "PATCH") ||
		!strings.Contains(resp.Header.Get("Access-Control-Allow-Methods"), "DELETE") {
		t.Fatalf("preflight: %d %v", resp.StatusCode, resp.Header)
	}

	req, _ = http.NewRequest("GET", srv.URL+"/docs", nil)
	req.Header.Set("Origin", "https://evil.example")
	resp, _ = http.DefaultClient.Do(req)
	resp.Body.Close()
	if resp.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Fatal("a foreign origin was allowed")
	}
}
