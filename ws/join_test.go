package ws

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jagapathi20/weave/crdt"
)

// typedDoc builds a document of n characters typed in order, owned by site "base".
func typedDoc(n int) *crdt.Document {
	d := crdt.NewDocument("server")
	anchor := crdt.StartOfDocument()
	var prev crdt.InsertOp
	for i := 0; i < n; i++ {
		prev = crdt.InsertOp{ID: crdt.ID{Counter: uint64(i + 1), SiteID: "base"}, Value: rune('a' + i%26), LeftOrigin: anchor}
		d.ApplyRemoteInsert(prev)
		anchor = prev.ID
	}
	return d
}

// gatedHub starts a hub whose snapshot encodings wait until gate is closed, so a
// test can hold joins "in flight" for as long as it likes.
func gatedHub(doc *crdt.Document, gate chan struct{}) *Hub {
	h := NewHub(doc)
	h.testJoinGate = func(string) <-chan struct{} { return gate }
	go h.Run()
	return h
}

func registerNoWait(h *Hub, id string) *Client {
	c := newTestClient(h, id)
	c.send = make(chan []byte, 8192)
	h.register <- c
	return c
}

// ---- the point of the stage ------------------------------------------------------

// While a client's snapshot of a large document is being encoded, the hub must
// keep accepting edits at full speed.
func TestJoinDoesNotBlockTheHub(t *testing.T) {
	h := NewHub(typedDoc(100_000))
	go h.Run()

	writer := registerNoWait(h, "writer")
	recv(t, writer) // the writer's own snapshot (expensive: about 200 ms for 100k characters)

	registerNoWait(h, "joiner") // its snapshot is encoded NOW, off the hub

	local := crdt.NewDocument("w")
	anchor := crdt.StartOfDocument()
	var worst time.Duration
	for i := 0; i < 100; i++ {
		op, _ := local.LocalInsert(anchor, 'x')
		anchor = op.ID
		start := time.Now()
		h.insertIn <- insertRequest{from: writer, op: op}
		if d := time.Since(start); d > worst {
			worst = d
		}
	}
	t.Logf("slowest edit while a 100,000-character snapshot was being encoded: %v", worst)
	if worst > 50*time.Millisecond {
		t.Fatalf("an edit waited %v: the hub was blocked while a client joined", worst)
	}
}

// ---- ordering: snapshot first, then exactly the edits made after it ---------------

func TestEditsMadeWhileJoiningArriveAfterTheSnapshotInOrder(t *testing.T) {
	gate := make(chan struct{})
	h := gatedHub(typedDoc(50), gate)

	writer := &Client{hub: h, siteID: "writer", send: make(chan []byte, 8192)} // not registered: just a sender

	pre := chain("pre", 3)
	for _, op := range pre {
		h.insertIn <- insertRequest{from: writer, op: op}
	}

	joiner := registerNoWait(h, "joiner") // the document is frozen here: base(50) + pre(3)

	post := chain("post", 5)
	for _, op := range post {
		h.insertIn <- insertRequest{from: writer, op: op}
	}
	h.deleteIn <- deleteRequest{from: writer, op: crdt.DeleteOp{ID: crdt.ID{Counter: 1, SiteID: "base"}}}

	select {
	case raw := <-joiner.send:
		t.Fatalf("a message arrived before the snapshot was ready: %s", raw)
	case <-time.After(100 * time.Millisecond):
	}

	close(gate)

	first := recv(t, joiner)
	var sp SyncPayload
	json.Unmarshal(first.Payload, &sp)
	if first.Type != MsgSync {
		t.Fatalf("first message = %s, want sync", first.Type)
	}
	if len(sp.Ops) != 53 {
		t.Fatalf("the snapshot has %d ops, want exactly the 53 applied before registration", len(sp.Ops))
	}
	for i, want := range post {
		env := recv(t, joiner)
		var ip InsertPayload
		json.Unmarshal(env.Payload, &ip)
		if env.Type != MsgInsertAck || ip.ID != toWireID(want.ID) {
			t.Fatalf("buffered message %d = %s %+v, want the insert %v", i, env.Type, ip.ID, want.ID)
		}
	}
	if env := recv(t, joiner); env.Type != MsgDeleteAck {
		t.Fatalf("the buffered delete arrived as %s", env.Type)
	}
	expectNoMessage(t, joiner) // nothing duplicated, nothing extra
}

// The replica a joiner builds from "snapshot + buffered edits + later edits"
// must equal the hub's document, whatever the interleaving.
func TestJoinerConvergesWithEditsBeforeDuringAndAfterTheSnapshot(t *testing.T) {
	for round := 0; round < 20; round++ {
		h := NewHub(typedDoc(2_000))
		go h.Run()
		writer := &Client{hub: h, siteID: "writer", send: make(chan []byte, 8192)}

		ops := chain(fmt.Sprintf("w%d", round), 300)
		var wg sync.WaitGroup
		wg.Add(1)
		go func() { // a stream of edits that overlaps the join
			defer wg.Done()
			for _, op := range ops {
				h.insertIn <- insertRequest{from: writer, op: op}
			}
		}()
		time.Sleep(time.Duration(round%4) * time.Millisecond)
		joiner := registerNoWait(h, "joiner")
		wg.Wait()

		replica := crdt.NewDocument("replica")
		deadline := time.After(5 * time.Second)
		for replica.Stats().Chars < 2_300 {
			select {
			case raw := <-joiner.send:
				if err := applyMsg(raw, replica); err != nil {
					t.Fatalf("round %d: %v", round, err)
				}
			case <-deadline:
				t.Fatalf("round %d: joiner only has %d of 2300 characters", round, replica.Stats().Chars)
			}
		}
		expectNoMessage(t, joiner)
		if fmt.Sprint(replica.Snapshot()) != fmt.Sprint(h.doc.Snapshot()) {
			t.Fatalf("round %d: joiner diverged from the hub", round)
		}
	}
}

// ---- bounds and lifecycle -------------------------------------------------------------

func TestClientLeavingWhileJoiningIsHarmless(t *testing.T) {
	gate := make(chan struct{})
	h := gatedHub(typedDoc(10), gate)

	gone := registerNoWait(h, "gone")
	h.Unregister(gone) // leaves before its snapshot is ready
	close(gate)

	stay := registerNoWait(h, "stay")
	if env := recv(t, stay); env.Type != MsgSync {
		t.Fatalf("a later joiner got %s", env.Type)
	}
	op := chain("w", 1)[0]
	h.insertIn <- insertRequest{from: &Client{send: make(chan []byte, 4)}, op: op}
	if env := recv(t, stay); env.Type != MsgInsertAck {
		t.Fatalf("hub stopped working after a joiner left early: %s", env.Type)
	}
	select {
	case raw, ok := <-gone.send:
		if ok {
			t.Fatalf("a client that left received %s", raw)
		}
	default:
		t.Fatal("the client that left should have been closed")
	}
}

func TestClientTooSlowToJoinIsDropped(t *testing.T) {
	gate := make(chan struct{})
	h := gatedHub(typedDoc(10), gate)
	writer := &Client{hub: h, siteID: "writer", send: make(chan []byte, 4)}
	joiner := registerNoWait(h, "joiner")

	for _, op := range chain("w", maxJoinBuffer+20) {
		h.insertIn <- insertRequest{from: writer, op: op}
	}
	closed := false
	deadline := time.After(2 * time.Second)
	for !closed {
		select {
		case _, ok := <-joiner.send:
			closed = !ok
		case <-deadline:
			t.Fatal("a joiner with an unbounded backlog was not dropped")
		}
	}
	close(gate) // the hub must carry on normally
	other := registerNoWait(h, "other")
	if env := recv(t, other); env.Type != MsgSync {
		t.Fatalf("hub unusable after dropping a slow joiner: %s", env.Type)
	}
}

func TestConcurrentSnapshotEncodingsAreBounded(t *testing.T) {
	gate := make(chan struct{})
	h := gatedHub(typedDoc(100), gate)

	clients := make([]*Client, 25)
	for i := range clients {
		clients[i] = registerNoWait(h, fmt.Sprintf("c%d", i))
	}
	waitFor(t, 2*time.Second, "the first encodings to start", func() bool { return h.encodesNow.Load() == maxConcurrentJoinEncodes })
	time.Sleep(100 * time.Millisecond)
	if n := h.encodesNow.Load(); n > maxConcurrentJoinEncodes {
		t.Fatalf("%d encodings at once, limit is %d", n, maxConcurrentJoinEncodes)
	}

	close(gate)
	for i, c := range clients {
		if env := recv(t, c); env.Type != MsgSync {
			t.Fatalf("client %d got %s", i, env.Type)
		}
	}
	if m := h.encodesMax.Load(); m > maxConcurrentJoinEncodes || m < 1 {
		t.Fatalf("the highest concurrency was %d, want between 1 and %d", m, maxConcurrentJoinEncodes)
	}
}

// A client still waiting for its snapshot counts as being present: the hub
// must not retire as "idle" underneath it.
func TestHubWithAJoinerInFlightIsNotRetiredAsIdle(t *testing.T) {
	gate := make(chan struct{})
	h := NewHub(typedDoc(10))
	h.testJoinGate = func(string) <-chan struct{} { return gate }
	h.idleAfter = 50 * time.Millisecond
	go h.Run()

	joiner := registerNoWait(h, "joiner")
	time.Sleep(250 * time.Millisecond) // five idle periods
	select {
	case <-h.stopped:
		t.Fatal("the hub retired while a client was still joining")
	default:
	}

	close(gate)
	if env := recv(t, joiner); env.Type != MsgSync {
		t.Fatalf("got %s", env.Type)
	}
	h.Unregister(joiner)
	select {
	case <-h.stopped: // now it really is idle
	case <-time.After(2 * time.Second):
		t.Fatal("the hub never retired after its last client left")
	}
}

func TestStoppingTheHubDuringAJoinLeaksNothing(t *testing.T) {
	gate := make(chan struct{})
	h := gatedHub(typedDoc(10), gate)
	joiner := registerNoWait(h, "joiner")
	waitFor(t, 2*time.Second, "encoding to start", func() bool { return h.encodesNow.Load() == 1 })

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := h.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case _, ok := <-joiner.send:
		if ok {
			t.Fatal("unexpected message")
		}
	case <-time.After(time.Second):
		t.Fatal("the joining client was not disconnected when the hub stopped")
	}

	close(gate) // the encoder finishes and must not block on a hub that is gone
	waitFor(t, 2*time.Second, "the encoding goroutine to finish", func() bool { return h.encodesNow.Load() == 0 })
}

// A client's own edits are never echoed back to it, including edits it makes
// before its snapshot has arrived (its readPump starts right after Register).
func TestJoiningClientIsNotEchoedItsOwnEdits(t *testing.T) {
	gate := make(chan struct{})
	h := gatedHub(typedDoc(5), gate)
	joiner := registerNoWait(h, "joiner")

	own := chain("joiner-site", 3)
	for _, op := range own {
		h.insertIn <- insertRequest{from: joiner, op: op}
	}
	close(gate)

	if env := recv(t, joiner); env.Type != MsgSync {
		t.Fatalf("first message = %s", env.Type)
	}
	expectNoMessage(t, joiner)        // none of its own three inserts come back
	if h.doc.String() != "abcabcde" { // the three inserts are anchored at the document start
		t.Fatalf("the hub should still have applied them: %q", h.doc.String())
	}
}

// A client that leaves before its snapshot is ready must leave no trace: it
// must not become a member afterwards and keep the hub alive.
func TestJoinerThatLeftEarlyDoesNotKeepTheHubAlive(t *testing.T) {
	gate := make(chan struct{})
	h := NewHub(typedDoc(10))
	h.testJoinGate = func(string) <-chan struct{} { return gate }
	h.idleAfter = 50 * time.Millisecond
	go h.Run()

	gone := registerNoWait(h, "gone")
	h.Unregister(gone)
	close(gate) // the orphaned snapshot now finishes and is reported to the hub

	select {
	case <-h.stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("the hub never retired: the orphaned joiner was added as a member")
	}
}

// The last CONNECTED client leaving must not make the hub look idle while
// another client is still waiting for its snapshot.
func TestHubDoesNotRetireWhileAJoinerIsInFlightEvenIfTheLastMemberLeaves(t *testing.T) {
	gate := make(chan struct{})
	h := NewHub(typedDoc(10))
	h.testJoinGate = func(site string) <-chan struct{} {
		if site == "joiner" {
			return gate // only the joiner is held up
		}
		return nil
	}
	h.idleAfter = 50 * time.Millisecond
	go h.Run()

	member := registerNoWait(h, "member")
	recv(t, member) // fully joined
	joiner := registerNoWait(h, "joiner")
	h.Unregister(member) // the last connected client leaves; the joiner is still in flight

	time.Sleep(250 * time.Millisecond) // five idle periods
	select {
	case <-h.stopped:
		t.Fatal("the hub retired while a client was still joining")
	default:
	}

	close(gate)
	if env := recv(t, joiner); env.Type != MsgSync {
		t.Fatalf("got %s", env.Type)
	}
}
