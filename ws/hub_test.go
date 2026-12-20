package ws

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/jagapathi20/weave/crdt"
)

// newTestClient builds a Client without a real WebSocket. The hub only
// touches c.send and c.siteID, so a nil conn is fine for hub-level tests.
func newTestClient(h *Hub, siteID string) *Client {
	return &Client{hub: h, siteID: siteID, send: make(chan []byte, sendBufferSize),
		m: noMetrics, log: slog.Default().With("site", siteID)}
}

func startHub(t *testing.T, doc *crdt.Document) *Hub {
	t.Helper()
	h := NewHub(doc)
	go h.Run()
	return h
}

func recv(t *testing.T, c *Client) Envelope {
	t.Helper()
	select {
	case raw, ok := <-c.send:
		if !ok {
			t.Fatalf("client %s channel closed unexpectedly", c.siteID)
		}
		env, err := decode(raw)
		if err != nil {
			t.Fatal(err)
		}
		return env
	case <-time.After(2 * time.Second):
		t.Fatalf("client %s: timed out waiting for a message", c.siteID)
		return Envelope{}
	}
}

func expectNoMessage(t *testing.T, c *Client) {
	t.Helper()
	select {
	case raw := <-c.send:
		t.Fatalf("client %s: unexpected message %s", c.siteID, raw)
	case <-time.After(50 * time.Millisecond):
	}
}

// applyMsg applies one server->client message to a client-side replica.
func applyMsg(raw []byte, replica *crdt.Document) error {
	env, err := decode(raw)
	if err != nil {
		return err
	}
	switch env.Type {
	case MsgSync:
		var p SyncPayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			return err
		}
		for _, op := range p.Ops {
			if err := replica.ApplyRemoteInsert(op.toOp()); err != nil {
				return err
			}
		}
		for _, id := range p.Deleted {
			if err := replica.ApplyRemoteDelete(crdt.DeleteOp{ID: fromWireID(id)}); err != nil {
				return err
			}
		}
	case MsgInsertAck:
		var p InsertPayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			return err
		}
		return replica.ApplyRemoteInsert(p.toOp())
	case MsgDeleteAck:
		var p DeletePayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			return err
		}
		return replica.ApplyRemoteDelete(p.toOp())
	default:
		return fmt.Errorf("unexpected message type %s", env.Type)
	}
	return nil
}

func TestRegisterSendsSnapshotFirst(t *testing.T) {
	doc := crdt.NewDocument("server")
	a, _ := doc.LocalInsert(crdt.StartOfDocument(), 'h')
	doc.LocalInsert(a.ID, 'i')

	h := startHub(t, doc)
	c := newTestClient(h, "site-1")
	h.register <- c

	env := recv(t, c)
	if env.Type != MsgSync {
		t.Fatalf("first message = %s, want %s", env.Type, MsgSync)
	}
	var p SyncPayload
	if err := json.Unmarshal(env.Payload, &p); err != nil {
		t.Fatal(err)
	}
	if p.SiteID != "site-1" || len(p.Ops) != 2 {
		t.Fatalf("bad sync payload: %+v", p)
	}
}

// A client that registers BEFORE an op gets it exactly once, as a live
// message after the snapshot; a client that registers AFTER gets it inside
// the snapshot and NOT again as a live message.
func TestSnapshotPlusLiveOpsNoGapNoDuplicate(t *testing.T) {
	h := startHub(t, crdt.NewDocument("server"))

	writer := newTestClient(h, "writer")
	h.register <- writer
	recv(t, writer) // its own (empty) sync

	early := newTestClient(h, "early")
	h.register <- early
	if env := recv(t, early); env.Type != MsgSync {
		t.Fatalf("early first message = %s", env.Type)
	}

	wdoc := crdt.NewDocument("writer")
	op, _ := wdoc.LocalInsert(crdt.StartOfDocument(), 'X')
	h.insertIn <- insertRequest{from: writer, op: op}

	if env := recv(t, early); env.Type != MsgInsertAck {
		t.Fatalf("early second message = %s, want %s", env.Type, MsgInsertAck)
	}

	late := newTestClient(h, "late")
	h.register <- late
	env := recv(t, late)
	var p SyncPayload
	json.Unmarshal(env.Payload, &p)
	if env.Type != MsgSync || len(p.Ops) != 1 {
		t.Fatalf("late sync should contain the op, got type=%s ops=%d", env.Type, len(p.Ops))
	}
	expectNoMessage(t, late)   // not delivered a second time
	expectNoMessage(t, writer) // never echoed to its originator
}

// Stress: clients join at random moments while one writer streams inserts
// and deletes. Every client, however it interleaved, must end up with
// exactly the hub's document, and its FIRST message must be the sync.
func TestConcurrentJoinsConverge(t *testing.T) {
	const (
		joiners = 30
		opCount = 3000
	)
	h := startHub(t, crdt.NewDocument("server"))

	writer := newTestClient(h, "writer")
	h.register <- writer
	recv(t, writer)

	var wg sync.WaitGroup
	var registered sync.WaitGroup // Done() once the hub has accepted a joiner's register
	registered.Add(joiners)
	replicas := make([]*crdt.Document, joiners)
	for i := 0; i < joiners; i++ {
		replicas[i] = crdt.NewDocument(fmt.Sprintf("replica-%d", i))
	}
	clients := make([]*Client, joiners)

	for i := 0; i < joiners; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			time.Sleep(time.Duration(rand.Intn(3000)) * time.Microsecond)
			c := newTestClient(h, fmt.Sprintf("joiner-%d", i))
			// Big enough to hold every message of the run. The hub
			// deliberately DROPS a client whose buffer is full (slow-consumer
			// policy); this test is about snapshot correctness, not that
			// policy, so make dropping impossible.
			c.send = make(chan []byte, 2*opCount)
			clients[i] = c

			done := make(chan struct{})
			go func() { // drain concurrently so the hub never drops us
				defer close(done)
				first := true
				for raw := range c.send {
					if first {
						env, _ := decode(raw)
						if env.Type != MsgSync {
							t.Errorf("%s: first message was %s, not sync", c.siteID, env.Type)
						}
						first = false
					}
					if err := applyMsg(raw, replicas[i]); err != nil {
						t.Errorf("%s: apply: %v", c.siteID, err)
					}
				}
			}()
			h.register <- c
			registered.Done() // hub received it; it will fully process it before its next receive
			<-done            // returns after the hub closes c.send (unregister below)
		}(i)
	}

	// Writer: a chain of inserts with occasional deletes.
	wdoc := crdt.NewDocument("writer")
	anchor := crdt.StartOfDocument()
	var ids []crdt.ID
	for n := 0; n < opCount; n++ {
		if len(ids) > 5 && rand.Intn(5) == 0 {
			victim := ids[rand.Intn(len(ids))]
			op, err := wdoc.LocalDelete(victim)
			if err != nil {
				t.Fatal(err)
			}
			h.deleteIn <- deleteRequest{from: writer, op: op}
			continue
		}
		op, err := wdoc.LocalInsert(anchor, rune('a'+n%26))
		if err != nil {
			t.Fatal(err)
		}
		anchor = op.ID
		ids = append(ids, op.ID)
		h.insertIn <- insertRequest{from: writer, op: op}
		if n%97 == 0 {
			time.Sleep(50 * time.Microsecond) // let joiners interleave
		}
	}

	// Wait until every joiner's register has been accepted. Without this, an
	// unregister could reach the hub BEFORE its register, be ignored (unknown
	// client), and the joiner would then wait forever.
	// After that, unregister is handled by the hub loop AFTER every
	// broadcast above, so each client's channel already holds everything
	// it will ever receive: the barrier.
	registered.Wait()
	for _, c := range clients {
		h.unregister <- c
	}
	wg.Wait()

	want := fmt.Sprint(snapshotOf(h.doc))
	for i, r := range replicas {
		if got := fmt.Sprint(snapshotOf(r)); got != want {
			t.Fatalf("replica %d diverged from hub (len got=%d want=%d)", i, len(got), len(want))
		}
	}
	if h.doc.String() != wdoc.String() {
		t.Fatalf("hub document differs from writer's replica")
	}
}

func snapshotOf(d *crdt.Document) (ops []crdt.InsertOp, deleted []crdt.ID) {
	return d.Snapshot()
}
