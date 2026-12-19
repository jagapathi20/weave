package ws

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/jagapathi20/weave/auth"
	"github.com/jagapathi20/weave/crdt"
	"github.com/jagapathi20/weave/ownership"
)

// fakeAuth is an Authenticator the tests fully control: tickets and tokens
// with millisecond-precise expiry, and a switch that simulates the ticket
// store (Redis) being down.
type fakeAuth struct {
	mu        sync.Mutex
	tickets   map[string]auth.Identity
	tokens    map[string]auth.Identity
	redeemErr error
	n         int
}

func newFakeAuth() *fakeAuth {
	return &fakeAuth{tickets: map[string]auth.Identity{}, tokens: map[string]auth.Identity{}}
}

func (f *fakeAuth) name(prefix string) string { f.n++; return fmt.Sprintf("%s-%d", prefix, f.n) }

// ticket mints a single-use ticket for user, valid until now+ttl.
func (f *fakeAuth) ticket(user string, ttl time.Duration) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := f.name("ticket")
	f.tickets[k] = auth.Identity{UserID: user, ExpiresAt: time.Now().Add(ttl)}
	return k
}

func (f *fakeAuth) token(user string, ttl time.Duration) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := f.name("token")
	f.tokens[k] = auth.Identity{UserID: user, ExpiresAt: time.Now().Add(ttl)}
	return k
}

func (f *fakeAuth) VerifyAccess(tok string) (auth.Identity, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id, ok := f.tokens[tok]
	if !ok || !id.ExpiresAt.After(time.Now()) {
		return auth.Identity{}, auth.ErrInvalidToken
	}
	return id, nil
}

func (f *fakeAuth) RedeemTicket(_ context.Context, tk string) (auth.Identity, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.redeemErr != nil {
		return auth.Identity{}, f.redeemErr
	}
	id, ok := f.tickets[tk]
	delete(f.tickets, tk) // single use, even if it turns out to be expired
	if !ok || !id.ExpiresAt.After(time.Now()) {
		return auth.Identity{}, auth.ErrInvalidToken
	}
	return id, nil
}

func newAuthServer(t *testing.T, a Authenticator, opts ...ServerOption) (*HubManager, string) {
	t.Helper()
	mgr := NewHubManager(100)
	srv := NewServer(mgr, append([]ServerOption{WithAuth(a)}, opts...)...)
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", srv.ServeWS)
	ts := httptest.NewServer(mux)
	t.Cleanup(func() { ts.Close(); mgr.Shutdown(context.Background()) })
	return mgr, "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"
}

// dialAuth dials with an optional ticket and headers, returning the HTTP
// response when the handshake is refused.
func dialAuth(t *testing.T, wsURL, doc, ticket string, hdr http.Header) (*websocket.Conn, *http.Response, error) {
	t.Helper()
	q := url.Values{"doc": {doc}}
	if ticket != "" {
		q.Set("ticket", ticket)
	}
	conn, resp, err := websocket.DefaultDialer.Dial(wsURL+"?"+q.Encode(), hdr)
	if err == nil {
		t.Cleanup(func() { conn.Close() })
	}
	return conn, resp, err
}

func mustDial(t *testing.T, wsURL, doc, ticket string) *websocket.Conn {
	t.Helper()
	conn, resp, err := dialAuth(t, wsURL, doc, ticket, nil)
	if err != nil {
		t.Fatalf("dial %s: %v (resp %v)", doc, err, resp)
	}
	if env := readEnv(t, conn, 2*time.Second); env.Type != MsgSync {
		t.Fatalf("first message = %s, want sync", env.Type)
	}
	return conn
}

func status(resp *http.Response) int {
	if resp == nil {
		return 0
	}
	return resp.StatusCode
}

// readUntilClose reads until the server closes the connection and returns the
// close code, every message seen, and how long it took.
func readUntilClose(t *testing.T, conn *websocket.Conn, within time.Duration) (int, []Envelope, time.Duration) {
	t.Helper()
	start := time.Now()
	conn.SetReadDeadline(start.Add(within))
	var got []Envelope
	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			var ce *websocket.CloseError
			if errors.As(err, &ce) {
				return ce.Code, got, time.Since(start)
			}
			t.Fatalf("expected a close frame, got %v after %v", err, time.Since(start))
		}
		env, _ := decode(raw)
		got = append(got, env)
	}
}

func errorMessages(envs []Envelope) []string {
	var out []string
	for _, e := range envs {
		if e.Type == MsgError {
			var p ErrorPayload
			json.Unmarshal(e.Payload, &p)
			out = append(out, p.Message)
		}
	}
	return out
}

func sendRaw(t *testing.T, conn *websocket.Conn, typ MsgType, payload any) {
	t.Helper()
	raw, err := encode(typ, payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, raw); err != nil {
		t.Fatalf("write %s: %v", typ, err)
	}
}

// probeAlive proves the connection is still being served: an unknown message
// type is answered with an error message.
func probeAlive(t *testing.T, conn *websocket.Conn) {
	t.Helper()
	sendRaw(t, conn, "probe", struct{}{})
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		env := readEnv(t, conn, 2*time.Second)
		if env.Type == MsgError && strings.Contains(string(env.Payload), "unknown message type: probe") {
			return
		}
	}
	t.Fatal("no answer to the probe: the connection is not alive")
}

// ---- before the upgrade -------------------------------------------------------

func TestUnauthenticatedRequestsAreRefusedBeforeAnyHubExists(t *testing.T) {
	fa := newFakeAuth()
	mgr, wsURL := newAuthServer(t, fa)

	expired := fa.token("u1", -time.Second)
	cases := []struct {
		name   string
		ticket string
		hdr    http.Header
	}{
		{"no credentials", "", nil},
		{"unknown ticket", "nope", nil},
		{"expired ticket", fa.ticket("u1", -time.Second), nil},
		{"garbage bearer", "", http.Header{"Authorization": {"Bearer garbage"}}},
		{"expired bearer", "", http.Header{"Authorization": {"Bearer " + expired}}},
		{"basic auth", "", http.Header{"Authorization": {"Basic dTpw"}}},
		{"empty bearer", "", http.Header{"Authorization": {"Bearer "}}},
	}
	for i, c := range cases {
		_, resp, err := dialAuth(t, wsURL, fmt.Sprintf("doc-%d", i), c.ticket, c.hdr)
		if err == nil || status(resp) != http.StatusUnauthorized {
			t.Errorf("%s: status %d err %v, want 401", c.name, status(resp), err)
			continue
		}
		if !strings.HasPrefix(resp.Header.Get("WWW-Authenticate"), "Bearer") {
			t.Errorf("%s: 401 without WWW-Authenticate", c.name)
		}
	}
	if mgr.Len() != 0 {
		t.Fatalf("%d hubs were created for unauthenticated requests", mgr.Len())
	}
}

func TestTicketWorksExactlyOnce(t *testing.T) {
	fa := newFakeAuth()
	_, wsURL := newAuthServer(t, fa)
	tk := fa.ticket("u1", time.Minute)
	mustDial(t, wsURL, "doc", tk)
	if _, resp, err := dialAuth(t, wsURL, "doc", tk, nil); err == nil || status(resp) != 401 {
		t.Fatalf("second use of a ticket: status %d err %v, want 401", status(resp), err)
	}
}

func TestBearerHeaderAuthenticatesNonBrowserClients(t *testing.T) {
	fa := newFakeAuth()
	_, wsURL := newAuthServer(t, fa)
	tok := fa.token("u1", time.Minute)
	conn, resp, err := dialAuth(t, wsURL, "doc", "", http.Header{"Authorization": {"Bearer " + tok}})
	if err != nil {
		t.Fatalf("%v (%v)", err, resp)
	}
	if env := readEnv(t, conn, 2*time.Second); env.Type != MsgSync {
		t.Fatalf("first message %s", env.Type)
	}
	// unlike a ticket, a bearer token is reusable
	if _, _, err := dialAuth(t, wsURL, "doc", "", http.Header{"Authorization": {"Bearer " + tok}}); err != nil {
		t.Fatalf("second connection with the same access token: %v", err)
	}
}

// A request that is malformed must not burn the user's single-use ticket.
func TestBadRequestDoesNotConsumeTheTicket(t *testing.T) {
	fa := newFakeAuth()
	_, wsURL := newAuthServer(t, fa)
	tk := fa.ticket("u1", time.Minute)
	if _, resp, _ := dialAuth(t, wsURL, "bad doc!", tk, nil); status(resp) != 400 {
		t.Fatalf("status %d, want 400", status(resp))
	}
	mustDial(t, wsURL, "good-doc", tk) // still redeemable
}

func TestTicketStoreOutageIs503NotAnAuthFailure(t *testing.T) {
	fa := newFakeAuth()
	_, wsURL := newAuthServer(t, fa)
	fa.redeemErr = errors.New("redis: connection refused")
	_, resp, err := dialAuth(t, wsURL, "doc", "some-ticket", nil)
	if err == nil || status(resp) != http.StatusServiceUnavailable {
		t.Fatalf("status %d, want 503 (the caller did nothing wrong, so it must not be told 401)", status(resp))
	}
}

func TestAuthenticatedClientsStillCollaborate(t *testing.T) {
	fa := newFakeAuth()
	_, wsURL := newAuthServer(t, fa)
	a := mustDial(t, wsURL, "room", fa.ticket("alice", time.Minute))
	b := mustDial(t, wsURL, "room", fa.ticket("bob", time.Minute))

	op, _ := crdt.NewDocument("site-x").LocalInsert(crdt.StartOfDocument(), 'Q')
	sendInsert(t, a, op)
	env := readEnv(t, b, 2*time.Second)
	if env.Type != MsgInsertAck {
		t.Fatalf("bob got %s, want insert_ack", env.Type)
	}
}

// ---- after the upgrade: expiry and re-auth -------------------------------------

func TestConnectionIsClosedWhenTheTokenExpires(t *testing.T) {
	fa := newFakeAuth()
	_, wsURL := newAuthServer(t, fa)
	conn := mustDial(t, wsURL, "doc", fa.ticket("u1", 400*time.Millisecond))

	// The client sends nothing at all: only the TIMER can end this connection.
	code, msgs, took := readUntilClose(t, conn, 3*time.Second)
	if code != CloseAuthExpired {
		t.Fatalf("close code = %d, want %d", code, CloseAuthExpired)
	}
	if took < 250*time.Millisecond || took > 1500*time.Millisecond {
		t.Fatalf("closed after %v, want roughly the 400ms the token had left", took)
	}
	if e := errorMessages(msgs); len(e) == 0 || !strings.Contains(e[len(e)-1], "expired") {
		t.Fatalf("the client should be told why before the close frame: %v", e)
	}
}

func TestReauthExtendsTheConnection(t *testing.T) {
	fa := newFakeAuth()
	_, wsURL := newAuthServer(t, fa)
	conn := mustDial(t, wsURL, "doc", fa.ticket("u1", 500*time.Millisecond))

	time.Sleep(200 * time.Millisecond)
	fresh := fa.token("u1", 1500*time.Millisecond)
	sendRaw(t, conn, MsgReauth, ReauthPayload{Token: fresh})
	env := readEnv(t, conn, 2*time.Second)
	if env.Type != MsgReauthOK {
		t.Fatalf("got %s, want reauth_ok", env.Type)
	}
	var ok ReauthOKPayload
	json.Unmarshal(env.Payload, &ok)
	if want := fa.tokens[fresh].ExpiresAt.UnixMilli(); ok.ExpiresAt != want {
		t.Fatalf("reauth_ok.expiresAt = %d, want %d", ok.ExpiresAt, want)
	}

	// well past the ORIGINAL expiry (500ms), still alive
	time.Sleep(550 * time.Millisecond)
	probeAlive(t, conn)

	// ... and it ends at the NEW expiry
	code, _, _ := readUntilClose(t, conn, 3*time.Second)
	if code != CloseAuthExpired {
		t.Fatalf("close code = %d, want %d", code, CloseAuthExpired)
	}
}

// Re-auth can be repeated for as long as the client keeps renewing.
func TestRepeatedReauthKeepsAConnectionAliveIndefinitely(t *testing.T) {
	fa := newFakeAuth()
	_, wsURL := newAuthServer(t, fa)
	conn := mustDial(t, wsURL, "doc", fa.ticket("u1", 300*time.Millisecond))
	for i := 0; i < 6; i++ { // 6 x 150ms = 900ms, three times the first token's life
		time.Sleep(150 * time.Millisecond)
		sendRaw(t, conn, MsgReauth, ReauthPayload{Token: fa.token("u1", 300*time.Millisecond)})
		if env := readEnv(t, conn, 2*time.Second); env.Type != MsgReauthOK {
			t.Fatalf("round %d: %s", i, env.Type)
		}
	}
	probeAlive(t, conn)
}

// A bad token is an error message only: the connection keeps its current
// deadline, so a client can retry, and a stale token cannot be used to hold a
// connection open.
func TestFailedReauthDoesNotExtendNorKill(t *testing.T) {
	fa := newFakeAuth()
	_, wsURL := newAuthServer(t, fa)
	conn := mustDial(t, wsURL, "doc", fa.ticket("u1", 700*time.Millisecond))

	sendRaw(t, conn, MsgReauth, ReauthPayload{Token: "garbage"})
	sendRaw(t, conn, MsgReauth, ReauthPayload{Token: fa.token("u1", -time.Second)}) // expired
	for i := 0; i < 2; i++ {
		env := readEnv(t, conn, 2*time.Second)
		if env.Type != MsgError || !strings.Contains(string(env.Payload), "reauth failed") {
			t.Fatalf("reply %d = %s %s", i, env.Type, env.Payload)
		}
	}
	probeAlive(t, conn) // not killed...
	code, _, took := readUntilClose(t, conn, 3*time.Second)
	if code != CloseAuthExpired || took > 1200*time.Millisecond {
		t.Fatalf("code %d after %v: ...but the ORIGINAL deadline must still apply", code, took)
	}
}

func TestReauthWithAnotherUsersTokenClosesTheConnection(t *testing.T) {
	fa := newFakeAuth()
	_, wsURL := newAuthServer(t, fa)
	conn := mustDial(t, wsURL, "doc", fa.ticket("alice", time.Minute))
	sendRaw(t, conn, MsgReauth, ReauthPayload{Token: fa.token("mallory", time.Minute)})
	code, msgs, _ := readUntilClose(t, conn, 3*time.Second)
	if code != CloseAuthDenied {
		t.Fatalf("close code = %d, want %d", code, CloseAuthDenied)
	}
	if e := errorMessages(msgs); len(e) == 0 || !strings.Contains(e[0], "different user") {
		t.Fatalf("messages: %v", e)
	}
}

func TestReauthMalformedPayloadIsAnError(t *testing.T) {
	fa := newFakeAuth()
	_, wsURL := newAuthServer(t, fa)
	conn := mustDial(t, wsURL, "doc", fa.ticket("u1", time.Minute))
	raw, _ := json.Marshal(map[string]any{"type": "reauth", "payload": "not an object"})
	conn.WriteMessage(websocket.TextMessage, raw)
	if env := readEnv(t, conn, 2*time.Second); env.Type != MsgError || !strings.Contains(string(env.Payload), "bad reauth payload") {
		t.Fatalf("%s %s", env.Type, env.Payload)
	}
	probeAlive(t, conn)
}

func TestReauthWhenAuthIsOffIsAnError(t *testing.T) {
	_, url := newTestServer(t, 10) // no WithAuth
	conn, _ := dial(t, url, "doc")
	sendRaw(t, conn, MsgReauth, ReauthPayload{Token: "x"})
	env := readEnv(t, conn, 2*time.Second)
	if env.Type != MsgError || !strings.Contains(string(env.Payload), "not enabled") {
		t.Fatalf("%s %s", env.Type, env.Payload)
	}
}

// When a message and the expiry timer are BOTH ready, select picks one at
// random. Without the explicit clock check on the message path, a re-auth
// that arrives after the deadline would sometimes be honoured. This builds
// that situation deterministically: the hub is never started, so the client's
// first message blocks readPump while the deadline passes and a second message
// (the late re-auth) waits behind it. Run many times because select is random.
func TestMessageArrivingAfterTheDeadlineDoesNotExtendIt(t *testing.T) {
	for i := 0; i < 30; i++ {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			fa := newFakeAuth()
			hub := NewHub(crdt.NewDocument("server")) // deliberately NOT running
			mux := http.NewServeMux()
			mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
				conn, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					return
				}
				c := NewClient(hub, conn, "site-race")
				c.setAuth(fa, auth.Identity{UserID: "u1", ExpiresAt: time.Now().Add(150 * time.Millisecond)})
				go c.writePump()
				go c.readPump()
			})
			ts := httptest.NewServer(mux)
			defer ts.Close()
			conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(ts.URL, "http")+"/ws", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()

			op, _ := crdt.NewDocument("site-x").LocalInsert(crdt.StartOfDocument(), 'a')
			sendInsert(t, conn, op) // readPump blocks in submitInsert: the hub is not running
			time.Sleep(20 * time.Millisecond)
			sendRaw(t, conn, MsgReauth, ReauthPayload{Token: fa.token("u1", time.Minute)}) // a perfectly valid, but LATE, re-auth
			time.Sleep(300 * time.Millisecond)                                             // the deadline passes; the timer has fired
			close(hub.stopped)                                                             // unblock submitInsert: both the frame and the timer are now ready

			code, _, _ := readUntilClose(t, conn, 3*time.Second)
			if code != CloseAuthExpired {
				t.Fatalf("close code %d, want %d: a late re-auth extended an expired connection", code, CloseAuthExpired)
			}
		})
	}
}

// ---- resource hygiene ----------------------------------------------------------

func TestNoGoroutineLeakAcrossConnectionsAndExpiries(t *testing.T) {
	fa := newFakeAuth()
	_, wsURL := newAuthServer(t, fa)
	// A document's hub goroutine lives as long as the process (no idle eviction
	// in this manager), so create every hub FIRST: the baseline must include
	// them, and only PER-CONNECTION goroutines may grow.
	for _, doc := range []string{"leak-0", "leak-1", "leak-2", "leak-3", "leak-4", "leak-exp"} {
		mustDial(t, wsURL, doc, fa.ticket("u1", time.Minute)).Close()
	}
	time.Sleep(300 * time.Millisecond)
	base := runtime.NumGoroutine()

	for i := 0; i < 40; i++ { // clients that leave on their own
		conn := mustDial(t, wsURL, fmt.Sprintf("leak-%d", i%5), fa.ticket("u1", time.Minute))
		conn.Close()
	}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ { // clients the server expires
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			conn, _, err := dialAuth(t, wsURL, "leak-exp", fa.ticket("u1", 150*time.Millisecond), nil)
			if err != nil {
				t.Error(err)
				return
			}
			conn.SetReadDeadline(time.Now().Add(3 * time.Second))
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		}(i)
	}
	wg.Wait()

	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > base+4 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > base+4 {
		buf := make([]byte, 1<<16)
		t.Fatalf("goroutines: %d now vs %d before (+%d allowed)\n%s", n, base, 4, buf[:runtime.Stack(buf, true)])
	}
}

// ---- origins ---------------------------------------------------------------

func TestAllowedOrigins(t *testing.T) {
	mgr := NewHubManager(10)
	srv := NewServer(mgr, WithAllowedOrigins([]string{"https://app.example/"}))
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", srv.ServeWS)
	ts := httptest.NewServer(mux)
	defer ts.Close()
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws?doc=d"

	for _, c := range []struct {
		origin string
		ok     bool
	}{
		{"https://app.example", true},
		{"", true},     // not a browser
		{ts.URL, true}, // same origin as the server
		{"https://evil.example", false},
		{"https://app.example.evil.com", false},
		{"http://app.example", false},
	} {
		hdr := http.Header{}
		if c.origin != "" {
			hdr.Set("Origin", c.origin)
		}
		conn, resp, err := websocket.DefaultDialer.Dial(wsURL, hdr)
		if conn != nil {
			conn.Close()
		}
		if c.ok && err != nil {
			t.Errorf("origin %q refused: %v", c.origin, err)
		}
		if !c.ok && (err == nil || status(resp) != http.StatusForbidden) {
			t.Errorf("origin %q: status %d err %v, want 403", c.origin, status(resp), err)
		}
	}
}

// ---- auth + ownership -------------------------------------------------------

func startOwnedAuth(t *testing.T, kv ownership.KV, id string, a Authenticator, opts ...ServerOption) (*HubManager, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	u := "ws://" + ln.Addr().String() + "/ws"
	reg := ownership.New(kv, ownership.Info{ID: id, URL: u}, fastOwn)
	mgr := NewHubManager(100, WithOwnership(reg))
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", NewServer(mgr, append([]ServerOption{WithAuth(a)}, opts...)...).ServeWS)
	ts := httptest.NewUnstartedServer(mux)
	ts.Listener.Close()
	ts.Listener = ln
	ts.Start()
	t.Cleanup(func() { ts.Close(); mgr.Shutdown(context.Background()); reg.Close(context.Background()) })
	return mgr, u
}

// An unauthenticated caller must learn NOTHING about which instance owns a
// document, and an authenticated one who is redirected needs a NEW ticket: the
// first was consumed by the instance that redirected.
func TestAuthComesBeforeTheOwnerRedirect(t *testing.T) {
	fa := newFakeAuth()
	kv := ownership.NewMemoryKV()
	mgrA, urlA := startOwnedAuth(t, kv, "A", fa)
	mgrB, urlB := startOwnedAuth(t, kv, "B", fa)
	mustDial(t, urlA, "doc", fa.ticket("u1", time.Minute)) // A now owns "doc"

	if _, resp, err := dialAuth(t, urlB, "doc", "", nil); err == nil || status(resp) != 401 {
		t.Fatalf("unauthenticated request to the NON-owner: status %d err %v, want 401 (no owner leak)", status(resp), err)
	}

	tk := fa.ticket("u1", time.Minute)
	conn, _, err := dialAuth(t, urlB, "doc", tk, nil)
	if err != nil {
		t.Fatal(err)
	}
	if env := readEnv(t, conn, 2*time.Second); env.Type != MsgRedirect || !strings.Contains(string(env.Payload), `"A"`) {
		t.Fatalf("authenticated request to the non-owner: %s %s, want a redirect naming A", env.Type, env.Payload)
	}
	if code, _, _ := readUntilClose(t, conn, 2*time.Second); code != CloseRedirect {
		t.Fatalf("close code %d, want %d", code, CloseRedirect)
	}
	if _, resp, err := dialAuth(t, urlA, "doc", tk, nil); err == nil || status(resp) != 401 {
		t.Fatalf("reusing the consumed ticket at the owner: status %d, want 401", status(resp))
	}
	mustDial(t, urlA, "doc", fa.ticket("u1", time.Minute)) // a fresh ticket works at the owner
	if mgrB.Len() != 0 || mgrA.Len() != 1 {
		t.Fatalf("hubs: A=%d B=%d, want 1/0", mgrA.Len(), mgrB.Len())
	}
}

// ---- the real stack ---------------------------------------------------------

func TestEndToEndWithTheRealAuthService(t *testing.T) {
	store := auth.NewMemoryStore()
	key, _ := auth.NewKey("0123456789abcdef0123456789abcdef-e2e")
	svc, err := auth.NewService(store, auth.NewMemoryTicketStore(nil), auth.NewMemoryLimiter(nil), auth.Config{
		Keys: []auth.Key{key}, Hasher: auth.NewHasherWithParams(8, 1, 1, 4),
		AccessTTL: 3 * time.Second, AllowGuest: true, Logf: func(string, ...any) {},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, wsURL := newAuthServer(t, svc)
	bg := context.Background()

	alice, err := svc.Register(bg, "alice@example.com", "Alice", "correct horse", "1.1.1.1")
	if err != nil {
		t.Fatal(err)
	}
	bob, _ := svc.Register(bg, "bob@example.com", "Bob", "correct horse", "1.1.1.1")

	ticketFor := func(accessToken string) string {
		id, err := svc.VerifyAccess(accessToken)
		if err != nil {
			t.Fatal(err)
		}
		tk, err := svc.IssueTicket(bg, id)
		if err != nil {
			t.Fatal(err)
		}
		return tk
	}
	a := mustDial(t, wsURL, "shared", ticketFor(alice.AccessToken))
	b := mustDial(t, wsURL, "shared", ticketFor(bob.AccessToken))

	op, _ := crdt.NewDocument("site-x").LocalInsert(crdt.StartOfDocument(), 'H')
	sendInsert(t, a, op)
	if env := readEnv(t, b, 2*time.Second); env.Type != MsgInsertAck {
		t.Fatalf("bob got %s", env.Type)
	}

	// Alice's connection outlives her first access token by re-authenticating with a refreshed one.
	time.Sleep(1300 * time.Millisecond)
	renewed, err := svc.Refresh(bg, alice.RefreshToken)
	if err != nil {
		t.Fatal(err)
	}
	sendRaw(t, a, MsgReauth, ReauthPayload{Token: renewed.AccessToken})
	if env := readEnv(t, a, 2*time.Second); env.Type != MsgReauthOK {
		t.Fatalf("got %s, want reauth_ok", env.Type)
	}
	// Bob never re-authenticates: he is cut off at his token's expiry, Alice is not.
	if code, _, _ := readUntilClose(t, b, 4*time.Second); code != CloseAuthExpired {
		t.Fatalf("bob: close code %d, want %d", code, CloseAuthExpired)
	}
	probeAlive(t, a)

	// Bob's valid token is still not Alice's identity.
	sendRaw(t, a, MsgReauth, ReauthPayload{Token: bob.AccessToken})
	if code, _, _ := readUntilClose(t, a, 3*time.Second); code != CloseAuthDenied && code != CloseAuthExpired {
		t.Fatalf("alice with bob's token: close code %d", code)
	}

	// Logout: the refresh token dies, so no further access tokens can be minted.
	svc.Logout(bg, renewed.RefreshToken)
	if _, err := svc.Refresh(bg, renewed.RefreshToken); !errors.Is(err, auth.ErrInvalidToken) {
		t.Fatalf("refresh after logout: %v", err)
	}
}
