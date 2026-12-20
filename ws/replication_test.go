package ws

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"

	"github.com/jagapathi20/weave/bus"
	"github.com/jagapathi20/weave/crdt"
)

// startInstance runs one complete "server instance" (own HubManager, own
// HTTP server) wired to the given bus. Several instances sharing one
// MemoryBroker (or one Redis) behave like several processes behind a load balancer.
func startInstance(t *testing.T, b bus.Bus, opts ...ManagerOption) (*HubManager, string) {
	t.Helper()
	mgr := NewHubManager(100, append([]ManagerOption{WithBus(b)}, opts...)...)
	srv := NewServer(mgr)
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", srv.ServeWS)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return mgr, "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"
}

// peer wraps a connection with a background reader. A gorilla connection is
// permanently broken once a read deadline expires, so "assert nothing
// arrives" cannot be done by reading with a short deadline and carrying on.
// Instead one goroutine reads continuously and the test inspects a channel.
type peer struct {
	conn *websocket.Conn
	msgs chan Envelope
}

func newPeer(conn *websocket.Conn) *peer {
	p := &peer{conn: conn, msgs: make(chan Envelope, 64)}
	go func() {
		defer close(p.msgs)
		for {
			_, raw, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if env, err := decode(raw); err == nil {
				p.msgs <- env
			}
		}
	}()
	return p
}

func (p *peer) next(t *testing.T, who string) Envelope {
	t.Helper()
	select {
	case env, ok := <-p.msgs:
		if !ok {
			t.Fatalf("%s: connection closed", who)
		}
		return env
	case <-time.After(3 * time.Second):
		t.Fatalf("%s: timed out waiting for a message", who)
		return Envelope{}
	}
}

func (p *peer) expectSilence(t *testing.T, who string) {
	t.Helper()
	select {
	case env := <-p.msgs:
		t.Fatalf("%s: unexpected %s message", who, env.Type)
	case <-time.After(150 * time.Millisecond):
	}
}

func docDump(h *Hub) string {
	ops, del := h.doc.Snapshot()
	return fmt.Sprint(ops, del)
}

// The scenario shared by the in-memory and the real-Redis tests.
func runReplicationScenario(t *testing.T, busA, busB bus.Bus, doc string) {
	mgrA, urlA := startInstance(t, busA)
	mgrB, urlB := startInstance(t, busB)

	// dial returns only after the hub registered us, which happens after the
	// hub finished bootstrap, i.e. after it SUBSCRIBED. So once all three
	// are connected, both instances are listening.
	c1conn, site1 := dial(t, urlA, doc)
	c3conn, _ := dial(t, urlA, doc) // second client on the SAME instance as c1
	c2conn, _ := dial(t, urlB, doc) // client on the OTHER instance
	c1, c2, c3 := newPeer(c1conn), newPeer(c2conn), newPeer(c3conn)

	local := crdt.NewDocument(site1)
	op, _ := local.LocalInsert(crdt.StartOfDocument(), 'Z')
	sendInsert(t, c1conn, op)

	// Other instance: arrives through the bus.
	env := c2.next(t, "instance B client")
	var ip InsertPayload
	json.Unmarshal(env.Payload, &ip)
	if env.Type != MsgInsertAck || ip.ID != toWireID(op.ID) || ip.Value != 'Z' {
		t.Fatalf("instance B client got %s %+v", env.Type, ip)
	}
	// Same instance: local broadcast, exactly once (no duplicate via the bus).
	if env := c3.next(t, "local peer"); env.Type != MsgInsertAck {
		t.Fatalf("local peer got %s", env.Type)
	}
	c3.expectSilence(t, "local peer (duplicate check)")
	c1.expectSilence(t, "originator (must not be echoed)")

	// And back the other way: a delete made on B reaches A's clients.
	raw, _ := encode(MsgDelete, DeletePayload{ID: toWireID(op.ID)})
	if err := c2conn.WriteMessage(websocket.TextMessage, raw); err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]*peer{"c1": c1, "c3": c3} {
		if env := c.next(t, name); env.Type != MsgDeleteAck {
			t.Fatalf("%s got %s, want delete_ack", name, env.Type)
		}
	}
	c2.expectSilence(t, "delete originator (must not be echoed)")

	hubA, _ := mgrA.Get(doc)
	hubB, _ := mgrB.Get(doc)
	if docDump(hubA) != docDump(hubB) {
		t.Fatalf("instances diverged:\nA=%s\nB=%s", docDump(hubA), docDump(hubB))
	}
	if hubA.doc.String() != "" {
		t.Fatalf("after insert+delete the text should be empty, got %q", hubA.doc.String())
	}
	if hubA.DroppedPublishes()+hubB.DroppedPublishes() != 0 {
		t.Fatal("no publish should have been dropped")
	}
}

func TestTwoInstancesReplicate_Memory(t *testing.T) {
	broker := bus.NewMemoryBroker()
	runReplicationScenario(t, broker.NewBus("A"), broker.NewBus("B"), "doc-mem")
}

// REDIS_TEST_URL=redis://localhost:6379 go test ./ws -run Redis
func TestTwoInstancesReplicate_RealRedis(t *testing.T) {
	url := os.Getenv("REDIS_TEST_URL")
	if url == "" {
		t.Skip("set REDIS_TEST_URL to run against a real Redis")
	}
	o, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(o)
	t.Cleanup(func() { rdb.Close() })
	pctx, pcancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer pcancel()
	if err := rdb.Ping(pctx).Err(); err != nil {
		t.Fatalf("REDIS_TEST_URL is set but Redis is unreachable: %v (start Redis or unset the variable)", err)
	}
	doc := fmt.Sprintf("doc-redis-%d", time.Now().UnixNano())
	runReplicationScenario(t, bus.NewRedisBus(rdb, "A-"+doc), bus.NewRedisBus(rdb, "B-"+doc), doc)
}

// B must not re-publish what it received from A. A probe listening on the
// channel sees exactly one message per op, never two.
func TestRemoteOpsAreNotRepublished(t *testing.T) {
	broker := bus.NewMemoryBroker()
	_, urlA := startInstance(t, broker.NewBus("A"))
	_, urlB := startInstance(t, broker.NewBus("B"))

	probe, err := broker.NewBus("probe").Subscribe(context.Background(), "loop")
	if err != nil {
		t.Fatal(err)
	}

	c1, site1 := dial(t, urlA, "loop")
	c2conn, _ := dial(t, urlB, "loop")
	c2 := newPeer(c2conn)

	local := crdt.NewDocument(site1)
	anchor := crdt.StartOfDocument()
	const n = 5
	for i := 0; i < n; i++ {
		op, _ := local.LocalInsert(anchor, rune('a'+i))
		anchor = op.ID
		sendInsert(t, c1, op)
	}
	for i := 0; i < n; i++ {
		c2.next(t, "instance B client")
	}
	time.Sleep(200 * time.Millisecond) // time for any (wrong) echo to show up

	if got := len(probe.C()); got != n {
		t.Fatalf("probe saw %d messages for %d ops: remote ops were re-published", got, n)
	}
}

// One channel per document: traffic for doc "a" never reaches doc "b".
func TestReplicationIsPerDocument(t *testing.T) {
	broker := bus.NewMemoryBroker()
	_, urlA := startInstance(t, broker.NewBus("A"))
	mgrB, urlB := startInstance(t, broker.NewBus("B"))

	ca, siteA := dial(t, urlA, "a")
	cbconn, _ := dial(t, urlB, "b")
	cb := newPeer(cbconn)

	local := crdt.NewDocument(siteA)
	op, _ := local.LocalInsert(crdt.StartOfDocument(), 'x')
	sendInsert(t, ca, op)

	cb.expectSilence(t, "doc b client")
	hubB, _ := mgrB.Get("b")
	if hubB.doc.String() != "" {
		t.Fatalf("doc b was modified by doc a's traffic: %q", hubB.doc.String())
	}
}

// Cheap tripwire: the manager must hand its bus and loader to every hub it
// creates. If this fails, every replication test fails for the same reason.
func TestManagerWiresBusAndLoaderIntoHubs(t *testing.T) {
	broker := bus.NewMemoryBroker()
	loader := &gateLoader{started: make(chan struct{}), release: make(chan struct{})}
	mgr := NewHubManager(10, WithBus(broker.NewBus("A")), WithSnapshotLoader(loader))
	go func() { mgr.Get("wired") }()

	deadline := time.Now().Add(3 * time.Second)
	for {
		mgr.mu.Lock()
		h := mgr.hubs["wired"]
		mgr.mu.Unlock()
		if h != nil {
			if h.bus == nil || h.loader == nil {
				t.Fatalf("hub created without its bus/loader: bus=%v loader=%v", h.bus, h.loader)
			}
			close(loader.release)
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("hub was never created")
		}
		time.Sleep(time.Millisecond)
	}
}

// ---- bootstrap ordering -------------------------------------------------

type gateLoader struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
	ops     []crdt.InsertOp
}

func (g *gateLoader) Load(ctx context.Context, docID string) ([]crdt.InsertOp, []crdt.ID, error) {
	g.once.Do(func() { close(g.started) })
	<-g.release
	return g.ops, nil, nil
}

// Ops published WHILE the snapshot is loading must not be lost, and ops that
// are both in the snapshot and in the buffer must not break anything.
func TestBootstrapSubscribesFirstAndBuffersDuringLoad(t *testing.T) {
	broker := bus.NewMemoryBroker()

	// A chain of 10 characters authored by some other instance.
	remote := crdt.NewDocument("remote")
	var all []crdt.InsertOp
	anchor := crdt.StartOfDocument()
	for i := 0; i < 10; i++ {
		op, _ := remote.LocalInsert(anchor, rune('a'+i))
		anchor = op.ID
		all = append(all, op)
	}

	// The persisted snapshot only has the first 6 (it was taken earlier).
	loader := &gateLoader{started: make(chan struct{}), release: make(chan struct{}), ops: all[:6]}
	mgr := NewHubManager(10, WithBus(broker.NewBus("A")), WithSnapshotLoader(loader))

	hubCh := make(chan *Hub, 1)
	go func() { h, _ := mgr.Get("boot"); hubCh <- h }()
	select {
	case <-loader.started: // Subscribe has happened (it precedes Load); the load is now stalled
	case <-time.After(3 * time.Second):
		t.Fatal("the snapshot loader was never called: the hub is not running bootstrap " +
			"(is HubManager.Get setting h.bus / h.loader, and does Hub.Run call h.bootstrap()?)")
	}

	// Meanwhile instance B publishes ops 4..9 (4 and 5 overlap the snapshot).
	other := broker.NewBus("B")
	for _, op := range all[4:] {
		raw, _ := encode(MsgInsertAck, toInsertPayload(op))
		if err := other.Publish(context.Background(), "boot", bus.Message{Payload: raw}); err != nil {
			t.Fatal(err)
		}
	}
	close(loader.release)

	var hub *Hub
	select {
	case hub = <-hubCh:
	case <-time.After(3 * time.Second):
		t.Fatal("hub never became ready after the loader was released")
	}
	c := newTestClient(hub, "site-x")
	hub.register <- c // blocks until bootstrap is finished
	env := recv(t, c)
	var sp SyncPayload
	json.Unmarshal(env.Payload, &sp)
	if len(sp.Ops) != 10 {
		t.Fatalf("sync has %d ops, want 10: ops published during the load were lost", len(sp.Ops))
	}
	if hub.doc.String() != remote.String() {
		t.Fatalf("hub %q != remote %q", hub.doc.String(), remote.String())
	}
}

// ---- the hub must never wait for the bus --------------------------------

type stuckBus struct{}

func (stuckBus) Publish(ctx context.Context, docID string, msg bus.Message) error {
	<-ctx.Done() // a Redis that never answers
	return ctx.Err()
}
func (stuckBus) Subscribe(ctx context.Context, docID string) (bus.Subscription, error) {
	return stuckSub{}, nil
}

type stuckSub struct{}

func (stuckSub) C() <-chan bus.Message { return nil }
func (stuckSub) Close() error          { return nil }

func TestHubNeverBlocksOnSlowPublish(t *testing.T) {
	h := NewHub(crdt.NewDocument("server"))
	h.id = "stuck"
	h.bus = stuckBus{}
	go h.Run()

	writer := newTestClient(h, "w")
	h.register <- writer

	local := crdt.NewDocument("w")
	anchor := crdt.StartOfDocument()
	total := publishQueueSize + 300

	start := time.Now()
	for i := 0; i < total; i++ {
		op, _ := local.LocalInsert(anchor, 'x')
		anchor = op.ID
		h.insertIn <- insertRequest{from: writer, op: op}
	}
	if d := time.Since(start); d > publishTimeout {
		t.Fatalf("hub took %v for %d ops: it waited on the bus", d, total)
	}
	if h.DroppedPublishes() == 0 {
		t.Fatal("queue overflow should have been counted as dropped publishes")
	}
}
