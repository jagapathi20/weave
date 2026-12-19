package ws

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/jagapathi20/weave/crdt"
	"github.com/jagapathi20/weave/ownership"
)

var fastOwn = ownership.Options{TTL: 400 * time.Millisecond, RenewEvery: 100 * time.Millisecond, Margin: 100 * time.Millisecond}

// ownedInstance is one server instance taking part in document ownership.
type ownedInstance struct {
	id  string
	mgr *HubManager
	reg *ownership.Registry
	url string // ws://host:port/ws
}

// startOwned runs a full instance (registry + manager + HTTP server) sharing kv
// with the other instances of the test. The server's address is chosen first so
// the instance can advertise it as its public URL.
func startOwned(t *testing.T, kv ownership.KV, id string, opts ...ManagerOption) *ownedInstance {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	url := "ws://" + ln.Addr().String() + "/ws"

	reg := ownership.New(kv, ownership.Info{ID: id, URL: url}, fastOwn)
	mgr := NewHubManager(100, append([]ManagerOption{WithOwnership(reg)}, opts...)...)
	srv := NewServer(mgr)
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", srv.ServeWS)

	ts := httptest.NewUnstartedServer(mux)
	ts.Listener.Close()
	ts.Listener = ln
	ts.Start()
	t.Cleanup(func() {
		ts.Close()
		mgr.Shutdown(context.Background())
		reg.Close(context.Background())
	})
	return &ownedInstance{id: id, mgr: mgr, reg: reg, url: url}
}

func asNotOwner(err error) (*NotOwnerError, bool) {
	var no *NotOwnerError
	return no, errors.As(err, &no)
}

func TestOwnerGetsTheHubOthersAreToldWhoOwnsIt(t *testing.T) {
	kv := ownership.NewMemoryKV()
	a, b := startOwned(t, kv, "A"), startOwned(t, kv, "B")

	hubA, err := a.mgr.Get("doc")
	if err != nil {
		t.Fatal(err)
	}
	if again, _ := a.mgr.Get("doc"); again != hubA {
		t.Fatal("the owner must get its existing hub back")
	}

	_, err = b.mgr.Get("doc")
	no, ok := asNotOwner(err)
	if !ok || no.Owner.ID != "A" || no.Owner.URL != a.url {
		t.Fatalf("B: err = %v, want NotOwnerError naming A and its URL", err)
	}
	if b.mgr.Len() != 0 {
		t.Fatal("B must not have created a hub for a document it does not own")
	}
	if _, err := b.mgr.Get("other-doc"); err != nil {
		t.Fatalf("B can own a different document: %v", err)
	}
}

func TestConcurrentGetsAcrossInstancesCreateExactlyOneHub(t *testing.T) {
	kv := ownership.NewMemoryKV()
	insts := []*ownedInstance{startOwned(t, kv, "A"), startOwned(t, kv, "B"), startOwned(t, kv, "C")}

	var mu sync.Mutex
	hubs := map[*Hub]bool{}
	owners := map[string]bool{}
	var wg sync.WaitGroup
	for i := 0; i < 60; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			h, err := insts[i%3].mgr.Get("contended")
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				hubs[h] = true
			} else if no, ok := asNotOwner(err); ok {
				owners[no.Owner.ID] = true
			} else {
				t.Errorf("unexpected error: %v", err)
			}
		}(i)
	}
	wg.Wait()
	if len(hubs) != 1 {
		t.Fatalf("%d distinct hubs were created for one document, want exactly 1", len(hubs))
	}
	if len(owners) != 1 {
		t.Fatalf("clients were redirected to %d different owners, want 1: %v", len(owners), owners)
	}
}

func TestRedirectOverWebSocket(t *testing.T) {
	kv := ownership.NewMemoryKV()
	a, b := startOwned(t, kv, "A"), startOwned(t, kv, "B")
	dial(t, strings.TrimSuffix(a.url, "/ws")+"/ws", "doc") // a client on A: A now owns "doc"

	conn, resp, err := websocket.DefaultDialer.Dial(b.url+"?doc=doc", nil)
	if err != nil {
		t.Fatalf("the upgrade must succeed so the browser can receive the redirect message: %v", err)
	}
	defer conn.Close()

	var cookie string
	for _, c := range resp.Header.Values("Set-Cookie") {
		if strings.HasPrefix(c, "weave_instance=") {
			cookie = c
		}
	}
	if !strings.HasPrefix(cookie, "weave_instance=A") {
		t.Fatalf("upgrade response must set the weave_instance=A cookie for the load balancer, got %q", resp.Header.Values("Set-Cookie"))
	}

	conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, raw, err := conn.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	env, _ := decode(raw)
	var rp RedirectPayload
	json.Unmarshal(env.Payload, &rp)
	if env.Type != MsgRedirect || rp.Instance != "A" || rp.URL != a.url {
		t.Fatalf("first message = %s %+v, want a redirect naming A (%s)", env.Type, rp, a.url)
	}

	_, _, err = conn.ReadMessage()
	var ce *websocket.CloseError
	if !errors.As(err, &ce) || ce.Code != CloseRedirect {
		t.Fatalf("connection must close with code %d, got %v", CloseRedirect, err)
	}
	if b.mgr.Len() != 0 {
		t.Fatal("B created a hub while redirecting")
	}
}

// What a real client does: read the redirect, reconnect to the URL it names.
func TestClientFollowsTheRedirectAndGetsTheDocument(t *testing.T) {
	kv := ownership.NewMemoryKV()
	a, b := startOwned(t, kv, "A"), startOwned(t, kv, "B")
	c1, site1 := dial(t, a.url, "shared")
	sendInsert(t, c1, crdt.InsertOp{ID: crdt.ID{Counter: 1, SiteID: site1}, Value: 'Q', LeftOrigin: crdt.StartOfDocument()})
	time.Sleep(100 * time.Millisecond)

	conn, _, err := websocket.DefaultDialer.Dial(b.url+"?doc=shared", nil)
	if err != nil {
		t.Fatal(err)
	}
	_, raw, _ := conn.ReadMessage()
	conn.Close()
	env, _ := decode(raw)
	var rp RedirectPayload
	json.Unmarshal(env.Payload, &rp)

	c2, err := dialRaw(t, rp.URL, "shared") // reconnect where the redirect points
	if err != nil {
		t.Fatalf("following the redirect: %v", err)
	}
	if n := syncOpCount(t, c2); n != 1 {
		t.Fatalf("the owner's snapshot has %d ops, want 1", n)
	}
}

func TestOwnershipRegistryOutageFailsClosedWith503(t *testing.T) {
	kv := ownership.NewMemoryKV()
	a := startOwned(t, kv, "A")
	kv.SetFailing(true)

	if _, err := a.mgr.Get("doc"); !errors.Is(err, ErrOwnershipUnavailable) {
		t.Fatalf("err = %v, want ErrOwnershipUnavailable", err)
	}
	_, resp, err := websocket.DefaultDialer.Dial(a.url+"?doc=doc", nil)
	if err == nil || resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %v err = %v, want 503", resp, err)
	}
}

// ---- idle eviction ---------------------------------------------------------

func persistentOwned(t *testing.T, kv ownership.KV, id string, spy *spyStore, idle time.Duration) *ownedInstance {
	return startOwned(t, kv, id, WithPersistence(spy, 20*time.Millisecond), WithIdleTimeout(idle))
}

func TestIdleHubIsEvictedItsDocumentSurvivesAndOwnershipIsReleased(t *testing.T) {
	kv := ownership.NewMemoryKV()
	spy := newSpy()
	a := persistentOwned(t, kv, "A", spy, 150*time.Millisecond)
	b := startOwned(t, kv, "B", WithPersistence(spy, time.Hour))

	hub, _ := a.mgr.Get("doc")
	c := newTestClient(hub, "w")
	if _, err := a.mgr.Attach("doc", hub, c); err != nil {
		t.Fatal(err)
	}
	feed(hub, c, chain("w", 3))
	hub.Unregister(c) // the last client leaves

	waitFor(t, 3*time.Second, "the idle hub to be evicted", func() bool { return a.mgr.Len() == 0 })
	if got := spy.persistedLen("doc"); got != 3 {
		t.Fatalf("%d elements persisted at eviction, want 3", got)
	}

	// Ownership was released: B can take the document over IMMEDIATELY (no waiting for a TTL).
	hubB, err := b.mgr.Get("doc")
	if err != nil {
		t.Fatalf("B could not take over right after the release: %v", err)
	}
	cb := newTestClient(hubB, "r")
	hubB.Register(cb)
	recv(t, cb)
	if hubB.doc.String() != "abc" {
		t.Fatalf("B loaded %q, want the evicted document %q", hubB.doc.String(), "abc")
	}
}

func TestHubIsNotEvictedWhileAClientIsConnected(t *testing.T) {
	kv := ownership.NewMemoryKV()
	a := persistentOwned(t, kv, "A", newSpy(), 80*time.Millisecond)
	hub, _ := a.mgr.Get("doc")
	c := newTestClient(hub, "w")
	a.mgr.Attach("doc", hub, c)

	time.Sleep(500 * time.Millisecond) // six idle periods
	if a.mgr.Len() != 1 {
		t.Fatal("a hub with a connected client was evicted")
	}

	// Leaving and coming back before the idle period ends keeps it too.
	hub.Unregister(c)
	time.Sleep(30 * time.Millisecond)
	c2 := newTestClient(hub, "w2")
	if _, err := a.mgr.Attach("doc", hub, c2); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	if a.mgr.Len() != 1 {
		t.Fatal("the idle countdown was not cancelled by a new client")
	}
}

// Without persistence an evicted document would simply be lost, so it must never be evicted.
func TestNoEvictionWithoutPersistence(t *testing.T) {
	kv := ownership.NewMemoryKV()
	a := startOwned(t, kv, "A", WithIdleTimeout(50*time.Millisecond))
	hub, _ := a.mgr.Get("doc")
	c := newTestClient(hub, "w")
	a.mgr.Attach("doc", hub, c)
	feed(hub, c, chain("w", 2))
	hub.Unregister(c)

	time.Sleep(400 * time.Millisecond)
	if a.mgr.Len() != 1 || hub.doc.String() != "ab" {
		t.Fatal("an unsaved document was evicted: its content would be lost")
	}
}

// The hard one: documents are evicted and recreated constantly while clients
// keep joining and editing. Every edit must survive, nobody may deadlock, and
// `-race` must stay quiet.
func TestEvictionRacesWithJoinsLoseNoEditsAndDeadlockNothing(t *testing.T) {
	kv := ownership.NewMemoryKV()
	spy := newSpy()
	a := persistentOwned(t, kv, "A", spy, time.Millisecond) // retire as fast as possible

	const goroutines, iterations = 8, 60
	var wg sync.WaitGroup
	var failures atomic.Int64
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				hub, err := a.mgr.Get("hammer")
				if err != nil {
					failures.Add(1)
					t.Errorf("Get: %v", err)
					return
				}
				c := newTestClient(hub, fmt.Sprintf("g%d-%d", g, i))
				c.send = make(chan []byte, 8192)
				hub, err = a.mgr.Attach("hammer", hub, c)
				if err != nil {
					failures.Add(1)
					t.Errorf("Attach: %v", err)
					return
				}
				// One edit with a globally unique id, anchored at the document start.
				op, _ := crdt.NewDocument(fmt.Sprintf("site-%d-%d", g, i)).LocalInsert(crdt.StartOfDocument(), 'x')
				hub.submitInsert(insertRequest{from: c, op: op})
				time.Sleep(time.Duration(i%3) * time.Millisecond)
				hub.Unregister(c)
			}
		}(g)
	}

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("deadlock: the goroutines did not finish")
	}
	if failures.Load() != 0 {
		t.FailNow()
	}

	waitFor(t, 5*time.Second, "all hubs to be evicted", func() bool { return a.mgr.Len() == 0 })
	if got, want := spy.persistedLen("hammer"), goroutines*iterations; got != want {
		t.Fatalf("%d edits survived the constant eviction, want %d: edits were lost", got, want)
	}
}

// ---- lost lease ------------------------------------------------------------

func TestLostLeaseStopsTheHubWithoutFlushingAndDisconnectsClients(t *testing.T) {
	kv := ownership.NewMemoryKV()
	spy := newSpy()
	a := startOwned(t, kv, "A", WithPersistence(spy, time.Hour)) // the timer never flushes

	hub, _ := a.mgr.Get("doc")
	c := newTestClient(hub, "w")
	a.mgr.Attach("doc", hub, c)
	feed(hub, c, chain("w", 2)) // unsaved edits

	// Another instance takes the key (e.g. after a long network partition).
	kv.ForceSet(ownership.KeyFor("doc"), `{"id":"usurper","url":"ws://usurper/ws"}`, time.Minute)

	waitFor(t, 3*time.Second, "the hub to stop", func() bool { return a.mgr.Len() == 0 })
	if n := spy.saves.Load(); n != 0 {
		t.Fatalf("a hub that lost its lease flushed %d times: it could overwrite the new owner's data", n)
	}
	// its client was disconnected (channel closed after the queued messages)
	closed := false
	deadline := time.After(2 * time.Second)
	for !closed {
		select {
		case _, ok := <-c.send:
			closed = !ok
		case <-deadline:
			t.Fatal("the client was not disconnected")
		}
	}
	// And the manager now knows who the owner is.
	_, err := a.mgr.Get("doc")
	if no, ok := asNotOwner(err); !ok || no.Owner.ID != "usurper" {
		t.Fatalf("err = %v, want NotOwnerError naming the usurper", err)
	}
}

func TestShutdownReleasesOwnershipImmediately(t *testing.T) {
	kv := ownership.NewMemoryKV()
	a, b := startOwned(t, kv, "A"), startOwned(t, kv, "B")
	a.mgr.Get("doc")
	if _, err := b.mgr.Get("doc"); err == nil {
		t.Fatal("B should be redirected while A owns it")
	}
	if err := a.mgr.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := b.mgr.Get("doc"); err != nil {
		t.Fatalf("B should take over immediately after A shut down: %v", err)
	}
}

// ---- the closed-channel panic (open since Stage 2) ---------------------------

func TestSendingToAClosedClientNeverPanics(t *testing.T) {
	c := &Client{siteID: "x", send: make(chan []byte, 4)}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 500; j++ {
				c.sendError("boom") // what readPump does on a bad message
				c.trySend([]byte("x"))
			}
		}()
	}
	time.Sleep(time.Millisecond)
	c.closeSend() // what the hub does when it drops or releases the client
	c.closeSend() // and it may do it twice
	wg.Wait()
	if c.trySend([]byte("late")) {
		t.Fatal("trySend must report false once the client is closed")
	}
}

func TestStoppedHubNeverBlocksCallers(t *testing.T) {
	h := NewHub(crdt.NewDocument("server"))
	go h.Run()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := h.Stop(ctx); err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		c := newTestClient(h, "late")
		if err := h.Register(c); !errors.Is(err, ErrHubStopped) {
			t.Errorf("Register on a stopped hub = %v, want ErrHubStopped", err)
		}
		h.Unregister(c)
		h.submitInsert(insertRequest{from: c})
		h.submitDelete(deleteRequest{from: c})
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("a call on a stopped hub blocked forever")
	}
}

// Ownership must be handed over only AFTER the final snapshot is durable.
// Otherwise the next owner could load an older snapshot and silently drop edits.
func TestOwnershipIsHeldUntilTheFinalFlushCompletes(t *testing.T) {
	kv := ownership.NewMemoryKV()
	spy := newSpy()
	spy.gate = make(chan struct{}) // saving blocks until the test allows it
	a := startOwned(t, kv, "A", WithPersistence(spy, time.Hour), WithIdleTimeout(50*time.Millisecond))
	b := startOwned(t, kv, "B", WithPersistence(spy, time.Hour))

	hub, _ := a.mgr.Get("doc")
	c := newTestClient(hub, "w")
	a.mgr.Attach("doc", hub, c)
	feed(hub, c, chain("w", 3))
	hub.Unregister(c) // idle countdown starts, then the final flush starts and blocks

	select {
	case <-spy.started:
	case <-time.After(3 * time.Second):
		t.Fatal("the final flush never started")
	}

	// The flush is stuck mid-save: A must still be the owner.
	time.Sleep(150 * time.Millisecond)
	if _, err := b.mgr.Get("doc"); err == nil {
		t.Fatal("ownership was released before the final flush finished")
	}

	close(spy.gate) // the save completes
	var hubB *Hub
	waitFor(t, 3*time.Second, "B to take over after the flush", func() bool {
		h, err := b.mgr.Get("doc")
		hubB = h
		return err == nil
	})
	cb := newTestClient(hubB, "r")
	hubB.Register(cb)
	recv(t, cb)
	if hubB.doc.String() != "abc" {
		t.Fatalf("B loaded %q, want the complete document %q", hubB.doc.String(), "abc")
	}
}

// While a retiring hub is still writing its final snapshot, the manager must
// keep handing out THAT hub (callers then wait for it to finish) instead of
// creating a replacement. A replacement would load the snapshot from before
// the final flush, silently dropping the retiring hub's last edits.
func TestReplacementHubNeverLoadsAStaleSnapshot(t *testing.T) {
	kv := ownership.NewMemoryKV()
	spy := newSpy()
	spy.gate = make(chan struct{})
	a := startOwned(t, kv, "A", WithPersistence(spy, time.Hour), WithIdleTimeout(50*time.Millisecond))

	hub, _ := a.mgr.Get("doc")
	c := newTestClient(hub, "w")
	a.mgr.Attach("doc", hub, c)
	feed(hub, c, chain("w", 3))
	hub.Unregister(c)
	select {
	case <-spy.started: // the final flush is now stuck inside Save
	case <-time.After(3 * time.Second):
		t.Fatal("the final flush never started")
	}

	same, err := a.mgr.Get("doc")
	if err != nil || same != hub {
		t.Fatalf("while the final flush is running Get must return the retiring hub, got %p (err %v) want %p", same, err, hub)
	}

	attached := make(chan *Hub, 1)
	go func() {
		hh, err := a.mgr.Attach("doc", same, newTestClient(same, "newcomer"))
		if err != nil {
			t.Errorf("Attach: %v", err)
		}
		attached <- hh
	}()
	select {
	case <-attached:
		t.Fatal("a newcomer was attached before the retiring hub finished its flush")
	case <-time.After(150 * time.Millisecond):
	}

	close(spy.gate)
	select {
	case hh := <-attached:
		if hh == hub {
			t.Fatal("the newcomer ended up on the retired hub")
		}
		if hh.doc.String() != "abc" {
			t.Fatalf("the replacement hub loaded %q, want the complete document %q", hh.doc.String(), "abc")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the newcomer was never attached after the flush finished")
	}
}
