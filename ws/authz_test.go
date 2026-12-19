package ws

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/jagapathi20/weave/crdt"
	"github.com/jagapathi20/weave/meta"
	"github.com/jagapathi20/weave/ownership"
	"github.com/jagapathi20/weave/perms"
)

// fakeAuthz is an Authorizer the tests flip at will. A (doc, user) with no
// entry is "no such document".
type fakeAuthz struct {
	mu     sync.Mutex
	access map[string]meta.Access
	err    error
	calls  int
	// hook runs AFTER the answer has been decided and BEFORE it is returned:
	// it lets a test change permissions "while the query is in flight".
	hook func()
}

func newFakeAuthz() *fakeAuthz { return &fakeAuthz{access: map[string]meta.Access{}} }

func (f *fakeAuthz) set(doc, user string, a meta.Access) {
	f.mu.Lock()
	f.access[doc+"|"+user] = a
	f.mu.Unlock()
}

func (f *fakeAuthz) setErr(err error) {
	f.mu.Lock()
	f.err = err
	f.mu.Unlock()
}

func (f *fakeAuthz) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *fakeAuthz) AccessFor(_ context.Context, doc, user string) (meta.Access, error) {
	f.mu.Lock()
	f.calls++
	err, hook := f.err, f.hook
	a, ok := f.access[doc+"|"+user]
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	if err != nil {
		return meta.AccessNone, err
	}
	if !ok {
		return meta.AccessNone, fmt.Errorf("fake: %w", meta.ErrNotFound)
	}
	return a, nil
}

type authzEnv struct {
	fa     *fakeAuth
	az     *fakeAuthz
	router *perms.Router
	mgr    *HubManager
	url    string
}

func newAuthzEnv(t *testing.T, opts ...ServerOption) *authzEnv {
	t.Helper()
	e := &authzEnv{fa: newFakeAuth(), az: newFakeAuthz(), router: perms.NewRouter()}
	opts = append([]ServerOption{WithAuthorizer(e.az, e.router), WithPermRetry(100 * time.Millisecond)}, opts...)
	e.mgr, e.url = newAuthServer(t, e.fa, opts...)
	return e
}

func (e *authzEnv) dial(t *testing.T, doc, user string) *websocket.Conn {
	t.Helper()
	return mustDial(t, e.url, doc, e.fa.ticket(user, time.Minute))
}

// notify is what the Redis notifier would do on receiving an event.
func (e *authzEnv) notify(doc, user string) { e.router.Dispatch(perms.Event{DocID: doc, UserID: user}) }

// stream reads a connection in the background and delivers every message.
// (After a read deadline expires a gorilla connection is dead, so "nothing
// arrives" must be asserted with a reader goroutine, not short deadlines.)
func stream(conn *websocket.Conn) <-chan Envelope {
	ch := make(chan Envelope, 256)
	go func() {
		defer close(ch)
		for {
			_, raw, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if env, err := decode(raw); err == nil {
				ch <- env
			}
		}
	}()
	return ch
}

func next(t *testing.T, ch <-chan Envelope, d time.Duration) Envelope {
	t.Helper()
	select {
	case env, ok := <-ch:
		if !ok {
			t.Fatal("connection closed while waiting for a message")
		}
		return env
	case <-time.After(d):
		t.Fatalf("no message within %v", d)
		return Envelope{}
	}
}

// nextOfType skips other message types (errors etc.) until one of typ arrives.
func nextOfType(t *testing.T, ch <-chan Envelope, typ MsgType, d time.Duration) Envelope {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		select {
		case env, ok := <-ch:
			if !ok {
				t.Fatalf("connection closed while waiting for %s", typ)
			}
			if env.Type == typ {
				return env
			}
		case <-time.After(time.Until(deadline)):
		}
	}
	t.Fatalf("no %s message within %v", typ, d)
	return Envelope{}
}

func level(env Envelope) string {
	var p AccessPayload
	json.Unmarshal(env.Payload, &p)
	return p.Level
}

func quiet(t *testing.T, ch <-chan Envelope, d time.Duration) {
	t.Helper()
	select {
	case env, ok := <-ch:
		if ok {
			t.Fatalf("unexpected message %s %s", env.Type, env.Payload)
		}
		t.Fatal("connection closed unexpectedly")
	case <-time.After(d):
	}
}

func insertOp(site string, ch rune) crdt.InsertOp {
	op, _ := crdt.NewDocument(site).LocalInsert(crdt.StartOfDocument(), ch)
	return op
}

func opSite(env Envelope) string {
	var p InsertPayload
	json.Unmarshal(env.Payload, &p)
	return p.ID.SiteID
}

func waitWatchers(t *testing.T, r *perms.Router, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for r.Watchers() != want && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := r.Watchers(); got != want {
		t.Fatalf("watchers = %d, want %d", got, want)
	}
}

// ---- before the upgrade -------------------------------------------------------

func TestNoAccessIsA404IndistinguishableFromMissing(t *testing.T) {
	e := newAuthzEnv(t)
	e.az.set("private", "alice", meta.AccessNone) // exists, but not alice's
	// "missing" has no entry at all

	bodies := map[string]string{}
	for _, doc := range []string{"private", "missing"} {
		_, resp, err := dialAuth(t, e.url, doc, e.fa.ticket("alice", time.Minute), nil)
		if err == nil || status(resp) != http.StatusNotFound {
			t.Fatalf("%s: status %d, want 404", doc, status(resp))
		}
		b, _ := io.ReadAll(resp.Body)
		bodies[doc] = string(b)
	}
	if bodies["private"] != bodies["missing"] {
		t.Fatalf("responses differ, which would confirm that the document exists:\n%q\n%q", bodies["private"], bodies["missing"])
	}
	if e.mgr.Len() != 0 {
		t.Fatalf("%d hubs were created for requests that were refused", e.mgr.Len())
	}
	waitWatchers(t, e.router, 0) // the watch registered before the check is released on refusal
}

func TestAuthorizerOutageIs503BeforeAnyHub(t *testing.T) {
	e := newAuthzEnv(t)
	e.az.set("doc", "alice", meta.AccessWrite)
	e.az.setErr(errors.New("postgres: connection refused"))
	_, resp, err := dialAuth(t, e.url, "doc", e.fa.ticket("alice", time.Minute), nil)
	if err == nil || status(resp) != http.StatusServiceUnavailable {
		t.Fatalf("status %d, want 503 (not 404: the document may well exist)", status(resp))
	}
	if e.mgr.Len() != 0 {
		t.Fatal("a hub was created while authorization was unavailable")
	}
	waitWatchers(t, e.router, 0)
}

func TestAuthorizerWithoutAuthIsAMisconfiguration(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("NewServer accepted an Authorizer without authentication")
		}
	}()
	NewServer(NewHubManager(1), WithAuthorizer(newFakeAuthz(), perms.NewRouter()))
}

// ---- read-only enforcement -------------------------------------------------------

func TestReadOnlyUsersCanReadButTheirEditsNeverReachTheRoom(t *testing.T) {
	e := newAuthzEnv(t)
	e.az.set("doc", "alice", meta.AccessWrite)
	e.az.set("doc", "bob", meta.AccessRead)
	e.az.set("doc", "carol", meta.AccessRead)
	alice := e.dial(t, "doc", "alice")
	bob := e.dial(t, "doc", "bob")
	carol := e.dial(t, "doc", "carol")
	bobMsgs, carolMsgs := stream(bob), stream(carol)

	// alice writes a character that everyone receives. A read-only user also RECEIVES edits.
	first := insertOp("site-alice", 'A')
	sendInsert(t, alice, first)
	if opSite(nextOfType(t, carolMsgs, MsgInsertAck, 2*time.Second)) != "site-alice" ||
		opSite(nextOfType(t, bobMsgs, MsgInsertAck, 2*time.Second)) != "site-alice" {
		t.Fatal("a collaborator did not receive alice's edit")
	}

	// bob (read-only) tries to INSERT, and to DELETE alice's REAL character.
	// (Deleting a character that does not exist would be ignored by the hub
	// either way and would prove nothing about enforcement.)
	sendInsert(t, bob, insertOp("site-bob", 'B'))
	sendRaw(t, bob, MsgDelete, DeletePayload{ID: toWireID(first.ID)})
	// Exactly three replies, in any order: two errors and one access hint.
	var errs, hints int
	for i := 0; i < 3; i++ {
		env := next(t, bobMsgs, 2*time.Second)
		switch env.Type {
		case MsgError:
			errs++
			if !strings.Contains(string(env.Payload), "read-only") {
				t.Fatalf("error = %s", env.Payload)
			}
		case MsgAccess:
			hints++
			if got := level(env); got != "read" {
				t.Fatalf("access hint = %q, want read", got)
			}
		default:
			t.Fatalf("unexpected reply %s %s", env.Type, env.Payload)
		}
	}
	if errs != 2 || hints != 1 {
		t.Fatalf("errors=%d hints=%d, want 2 and 1", errs, hints)
	}

	// alice edits again. STRICTLY the next message carol sees must be alice's
	// insert: not bob's insert, and not a delete_ack for alice's character.
	sendInsert(t, alice, insertOp("site-alice2", 'C'))
	env := next(t, carolMsgs, 2*time.Second)
	if env.Type != MsgInsertAck || opSite(env) != "site-alice2" {
		t.Fatalf("carol's next message = %s %s: a read-only user's edit reached the room", env.Type, env.Payload)
	}
}

func TestOnlyOneAccessHintPerConnection(t *testing.T) {
	e := newAuthzEnv(t)
	e.az.set("doc", "bob", meta.AccessRead)
	bob := e.dial(t, "doc", "bob")
	msgs := stream(bob)
	for i := 0; i < 5; i++ {
		sendInsert(t, bob, insertOp("site-bob", 'x'))
	}
	hints, errs := 0, 0
	deadline := time.After(700 * time.Millisecond)
loop:
	for {
		select {
		case env := <-msgs:
			switch env.Type {
			case MsgAccess:
				hints++
			case MsgError:
				errs++
			}
		case <-deadline:
			break loop
		}
	}
	if hints != 1 || errs != 5 {
		t.Fatalf("hints=%d errors=%d, want 1 and 5 (rejections must not amplify into 2 messages each)", hints, errs)
	}
}

// ---- mid-session changes ---------------------------------------------------------------

func TestGrantAppliesToAnOpenConnection(t *testing.T) {
	e := newAuthzEnv(t)
	e.az.set("doc", "alice", meta.AccessWrite)
	e.az.set("doc", "bob", meta.AccessRead)
	e.dial(t, "doc", "alice")
	bob := e.dial(t, "doc", "bob")
	e.az.set("doc", "carol-reads", meta.AccessRead)
	carolMsgs := stream(e.dial(t, "doc", "carol-reads"))
	bobMsgs := stream(bob)

	e.az.set("doc", "bob", meta.AccessWrite)
	e.notify("doc", "bob")
	if got := level(nextOfType(t, bobMsgs, MsgAccess, 2*time.Second)); got != "write" {
		t.Fatalf("level = %q, want write", got)
	}
	sendInsert(t, bob, insertOp("site-bob", 'B'))
	if opSite(nextOfType(t, carolMsgs, MsgInsertAck, 2*time.Second)) != "site-bob" {
		t.Fatal("bob's edit after the grant did not reach the room")
	}
}

func TestDemotionAppliesToAnOpenConnection(t *testing.T) {
	e := newAuthzEnv(t)
	e.az.set("doc", "bob", meta.AccessWrite)
	e.az.set("doc", "carol", meta.AccessRead)
	bob := e.dial(t, "doc", "bob")
	carolMsgs := stream(e.dial(t, "doc", "carol"))
	bobMsgs := stream(bob)

	e.az.set("doc", "bob", meta.AccessRead)
	e.notify("doc", "bob")
	if got := level(nextOfType(t, bobMsgs, MsgAccess, 2*time.Second)); got != "read" {
		t.Fatalf("level = %q", got)
	}
	sendInsert(t, bob, insertOp("site-bob", 'B'))
	nextOfType(t, bobMsgs, MsgError, 2*time.Second)
	quiet(t, carolMsgs, 200*time.Millisecond) // the room never saw it
}

func TestRevocationClosesTheConnectionAndOnlyThatUsers(t *testing.T) {
	e := newAuthzEnv(t)
	e.az.set("doc", "alice", meta.AccessWrite)
	e.az.set("doc", "bob", meta.AccessWrite)
	alice := e.dial(t, "doc", "alice")
	bob := e.dial(t, "doc", "bob")
	waitWatchers(t, e.router, 2)

	e.az.set("doc", "bob", meta.AccessNone)
	e.notify("doc", "bob")
	code, msgs, took := readUntilClose(t, bob, 3*time.Second)
	if code != CloseAccessRevoked {
		t.Fatalf("close code = %d, want %d", code, CloseAccessRevoked)
	}
	if em := errorMessages(msgs); len(em) == 0 || !strings.Contains(em[len(em)-1], "removed") {
		t.Fatalf("the client should be told why: %v", em)
	}
	if took > time.Second {
		t.Fatalf("revocation took %v: it must be immediate, not wait for a poll or a token expiry", took)
	}
	probeAlive(t, alice)
	waitWatchers(t, e.router, 1) // bob's watch is released
}

func TestDeletedDocumentClosesEveryone(t *testing.T) {
	e := newAuthzEnv(t)
	for _, u := range []string{"alice", "bob"} {
		e.az.set("doc", u, meta.AccessWrite)
	}
	alice, bob := e.dial(t, "doc", "alice"), e.dial(t, "doc", "bob")
	e.az.mu.Lock()
	delete(e.az.access, "doc|alice")
	delete(e.az.access, "doc|bob")
	e.az.mu.Unlock()
	e.router.Dispatch(perms.Event{DocID: "doc", UserID: perms.AllUsers})
	for _, c := range []*websocket.Conn{alice, bob} {
		if code, _, _ := readUntilClose(t, c, 3*time.Second); code != CloseAccessRevoked {
			t.Fatalf("close code = %d, want %d", code, CloseAccessRevoked)
		}
	}
}

// Disabling link sharing is announced to the whole document, but only users
// who relied on the link may lose access.
func TestDocumentWideEventOnlyAffectsThoseWhoLoseAccess(t *testing.T) {
	e := newAuthzEnv(t)
	e.az.set("doc", "owner", meta.AccessOwner)
	e.az.set("doc", "collab", meta.AccessRead)
	e.az.set("doc", "visitor", meta.AccessWrite) // access came from the link
	e.az.set("other", "visitor", meta.AccessWrite)
	owner, collab := e.dial(t, "doc", "owner"), e.dial(t, "doc", "collab")
	visitor := e.dial(t, "doc", "visitor")
	otherDoc := e.dial(t, "other", "visitor")

	e.az.set("doc", "visitor", meta.AccessNone) // link turned off
	e.router.Dispatch(perms.Event{DocID: "doc", UserID: perms.AllUsers})
	if code, _, _ := readUntilClose(t, visitor, 3*time.Second); code != CloseAccessRevoked {
		t.Fatalf("visitor close code = %d", code)
	}
	probeAlive(t, owner)
	probeAlive(t, collab)
	probeAlive(t, otherDoc) // same user, different document: untouched
}

func TestEventsForOthersCauseNoQueries(t *testing.T) {
	e := newAuthzEnv(t)
	e.az.set("doc", "alice", meta.AccessWrite)
	e.dial(t, "doc", "alice")
	base := e.az.callCount()
	e.notify("doc", "bob")
	e.notify("elsewhere", "alice")
	e.notify("elsewhere", perms.AllUsers)
	time.Sleep(200 * time.Millisecond)
	if got := e.az.callCount() - base; got != 0 {
		t.Fatalf("%d permission queries for events that were not for this connection", got)
	}
}

func TestBurstOfEventsCoalescesIntoFewQueries(t *testing.T) {
	e := newAuthzEnv(t)
	e.az.set("doc", "alice", meta.AccessWrite)
	alice := e.dial(t, "doc", "alice")
	base := e.az.callCount()

	// What coalescing guarantees: events that arrive while a re-check is in
	// flight collapse into ONE pending signal (perms.Watch has a buffer of 1).
	// It does not bound queries for events spread out in time: with an instant
	// database, readPump can drain the signal between any two events. So hold
	// the first query "in the database", send the burst, then release it.
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	e.az.mu.Lock()
	e.az.hook = func() { once.Do(func() { close(entered); <-release }) }
	e.az.mu.Unlock()

	e.notify("doc", "alice")
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("the first event did not trigger a re-check")
	}
	for i := 0; i < 500; i++ {
		e.notify("doc", "alice")
	}
	close(release)
	// Give a wrongly uncoalesced implementation time to issue extra queries.
	// (This wait can only hide a failure, never cause one.)
	time.Sleep(200 * time.Millisecond)
	if got := e.az.callCount() - base; got != 2 {
		t.Fatalf("%d queries for 1 event + a burst of 500 during it, want 2 (the in-flight one and one coalesced re-check)", got)
	}
	probeAlive(t, alice)
}

// The event is a trigger, never a verdict: a forged event for someone whose
// access is intact changes nothing.
func TestSpuriousEventChangesNothing(t *testing.T) {
	e := newAuthzEnv(t)
	e.az.set("doc", "alice", meta.AccessWrite)
	alice := e.dial(t, "doc", "alice")
	msgs := stream(alice)
	e.notify("doc", "alice")
	quiet(t, msgs, 250*time.Millisecond) // same access: no message, no close
	sendInsert(t, alice, insertOp("site-alice", 'A'))
	e.dial(t, "doc", "alice") // still fully functional
}

// ---- the backstop for a lost event ------------------------------------------------------

func TestMissedEventIsCaughtAtReauth(t *testing.T) {
	e := newAuthzEnv(t)
	e.az.set("doc", "bob", meta.AccessWrite)
	bob := e.dial(t, "doc", "bob")

	e.az.set("doc", "bob", meta.AccessNone) // revoked, but the event is "lost"
	probeAlive(t, bob)                      // nothing noticed yet: this is the gap the backstop bounds

	sendRaw(t, bob, MsgReauth, ReauthPayload{Token: e.fa.token("bob", time.Minute)})
	code, msgs, _ := readUntilClose(t, bob, 3*time.Second)
	if code != CloseAccessRevoked {
		t.Fatalf("close code = %d, want %d: re-auth must re-check permissions", code, CloseAccessRevoked)
	}
	var sawOK bool
	for _, m := range msgs {
		sawOK = sawOK || m.Type == MsgReauthOK
	}
	if !sawOK {
		t.Fatal("the re-auth itself should still have been acknowledged")
	}
}

// ---- when the database cannot answer ----------------------------------------------------

func TestFailedRecheckPausesEditsThenRecovers(t *testing.T) {
	e := newAuthzEnv(t)
	e.az.set("doc", "bob", meta.AccessWrite)
	e.az.set("doc", "carol", meta.AccessRead)
	bob := e.dial(t, "doc", "bob")
	bobMsgs := stream(bob)
	carolMsgs := stream(e.dial(t, "doc", "carol"))

	e.az.setErr(errors.New("postgres down"))
	e.notify("doc", "bob")
	time.Sleep(50 * time.Millisecond)

	// Connected (a database blip must not disconnect every editor)...
	// ...but edits are paused until we can verify the permission.
	sendInsert(t, bob, insertOp("site-bob", 'B'))
	if env := nextOfType(t, bobMsgs, MsgError, 2*time.Second); !strings.Contains(string(env.Payload), "paused") {
		t.Fatalf("error = %s", env.Payload)
	}
	quiet(t, carolMsgs, 150*time.Millisecond)

	// The hint sent with that rejection reports the EFFECTIVE level: read.
	if got := level(nextOfType(t, bobMsgs, MsgAccess, 2*time.Second)); got != "read" {
		t.Fatalf("access hint during the outage = %q, want read (edits are paused)", got)
	}

	// The connection retries on its own while the outage lasts...
	base := e.az.callCount()
	time.Sleep(450 * time.Millisecond)
	if got := e.az.callCount() - base; got < 2 {
		t.Fatalf("only %d retries in 450ms with a 100ms retry interval", got)
	}
	// ...and recovers by itself when the database returns.
	e.az.setErr(nil)
	if got := level(nextOfType(t, bobMsgs, MsgAccess, 2*time.Second)); got != "write" {
		t.Fatalf("recovered level = %q, want write", got)
	}
	sendInsert(t, bob, insertOp("site-bob2", 'C'))
	if opSite(nextOfType(t, carolMsgs, MsgInsertAck, 2*time.Second)) != "site-bob2" {
		t.Fatal("edits did not resume after recovery")
	}
}

// An outage must not become a way to keep a revoked seat.
func TestRevocationDuringAnOutageIsNotForgotten(t *testing.T) {
	e := newAuthzEnv(t)
	e.az.set("doc", "bob", meta.AccessWrite)
	bob := e.dial(t, "doc", "bob")

	e.az.setErr(errors.New("postgres down"))
	e.az.set("doc", "bob", meta.AccessNone)
	e.notify("doc", "bob")
	time.Sleep(150 * time.Millisecond)
	e.az.setErr(nil) // the database returns, and now says: no access
	if code, _, _ := readUntilClose(t, bob, 3*time.Second); code != CloseAccessRevoked {
		t.Fatalf("close code = %d, want %d", code, CloseAccessRevoked)
	}
}

// ---- ordering: watch BEFORE the read ------------------------------------------------------

// A revocation that lands WHILE the upgrade's permission query is running must
// not be lost. The query returns the old answer (write); only the watch,
// registered before the query, can catch the change.
func TestRevocationDuringTheUpgradeIsNotLost(t *testing.T) {
	e := newAuthzEnv(t)
	e.az.set("doc", "bob", meta.AccessWrite)
	var once sync.Once
	e.az.hook = func() {
		once.Do(func() {
			e.az.set("doc", "bob", meta.AccessNone) // revoked while the first query is in flight...
			e.notify("doc", "bob")                  // ...and announced
		})
	}
	// Raw dial: the pending signal fires as soon as readPump starts, which can
	// be before the asynchronous sync arrives, so "sync first" does not apply
	// to a connection that is revoked this early.
	bob, resp, err := dialAuth(t, e.url, "doc", e.fa.ticket("bob", time.Minute), nil) // the first check still said "write"
	if err != nil {
		t.Fatalf("the upgrade itself should succeed: %v %v", err, resp)
	}
	if code, _, _ := readUntilClose(t, bob, 3*time.Second); code != CloseAccessRevoked {
		t.Fatalf("close code = %d, want %d: the event raced the upgrade and was lost", code, CloseAccessRevoked)
	}
}

// ---- resource hygiene ---------------------------------------------------------------------

func TestWatchesAreReleasedOnEveryExitPath(t *testing.T) {
	e := newAuthzEnv(t)
	e.az.set("doc", "alice", meta.AccessWrite)
	e.az.set("doc", "bob", meta.AccessWrite)

	a := e.dial(t, "doc", "alice")
	a.Close() // client leaves
	b := e.dial(t, "doc", "bob")
	e.az.set("doc", "bob", meta.AccessNone)
	e.notify("doc", "bob") // revoked
	readUntilClose(t, b, 3*time.Second)
	dialAuth(t, e.url, "nope", e.fa.ticket("alice", time.Minute), nil) // refused with 404
	e.fa.mu.Lock()
	e.fa.redeemErr = errors.New("redis down")
	e.fa.mu.Unlock()
	dialAuth(t, e.url, "doc", "x", nil) // refused with 503 before any watch exists
	waitWatchers(t, e.router, 0)
}

func TestExpiryReleasesTheWatch(t *testing.T) {
	e := newAuthzEnv(t)
	e.az.set("doc", "alice", meta.AccessWrite)
	c := mustDial(t, e.url, "doc", e.fa.ticket("alice", 250*time.Millisecond))
	readUntilClose(t, c, 3*time.Second)
	waitWatchers(t, e.router, 0)
}

// ---- authorization comes before the owner redirect -----------------------------------------

func TestNoAccessUserIsNotToldWhoOwnsTheDocument(t *testing.T) {
	fa, az, router := newFakeAuth(), newFakeAuthz(), perms.NewRouter()
	az.set("doc", "owner", meta.AccessOwner)
	az.set("doc", "stranger", meta.AccessNone)
	kv := ownership.NewMemoryKV()
	opts := []ServerOption{WithAuthorizer(az, router)}
	mgrA, urlA := startOwnedAuth(t, kv, "A", fa, opts...)
	_, urlB := startOwnedAuth(t, kv, "B", fa, opts...)
	mustDial(t, urlA, "doc", fa.ticket("owner", time.Minute)) // A owns the lease now
	if mgrA.Len() != 1 {
		t.Fatal("setup")
	}

	// A stranger asking the NON-owner gets a plain 404, not a redirect naming A.
	_, resp, err := dialAuth(t, urlB, "doc", fa.ticket("stranger", time.Minute), nil)
	if err == nil || status(resp) != http.StatusNotFound {
		t.Fatalf("stranger at the non-owner: status %d, want 404 (a redirect would reveal the owner instance)", status(resp))
	}
	// An authorized user IS redirected, as in Stage 7.
	conn, _, err := dialAuth(t, urlB, "doc", fa.ticket("owner", time.Minute), nil)
	if err != nil {
		t.Fatal(err)
	}
	if env := readEnv(t, conn, 2*time.Second); env.Type != MsgRedirect {
		t.Fatalf("authorized user got %s, want redirect", env.Type)
	}
	waitWatchers(t, router, 1) // only the owner's live connection at A remains
}
