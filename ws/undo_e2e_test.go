package ws

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/jagapathi20/weave/editor"
)

// undoClient is one user: an Editor plus a real WebSocket connection to the server.
// Only the test goroutine touches the Editor; a background goroutine just
// collects raw messages, so the Editor needs no locking.
type undoClient struct {
	t     *testing.T
	ed    *editor.Editor
	conn  *websocket.Conn
	in    chan []byte
	sent  map[MsgType]int // what this client sent, by message type
	label string
}

func newUndoClient(t *testing.T, wsURL, doc, label string) *undoClient {
	t.Helper()
	conn, _, err := websocket.DefaultDialer.Dial(wsURL+"?doc="+doc, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	c := &undoClient{t: t, conn: conn, in: make(chan []byte, 4096), sent: map[MsgType]int{}, label: label}
	go func() {
		for {
			_, raw, err := conn.ReadMessage()
			if err != nil {
				return
			}
			c.in <- raw
		}
	}()

	// The first message is the snapshot; the site id the server assigned is
	// the identity this editor must use.
	raw := <-c.in
	env, _ := decode(raw)
	if env.Type != MsgSync {
		t.Fatalf("%s: first message = %s", label, env.Type)
	}
	site := siteIDOf(t, env)
	c.ed = editor.New(site)
	if err := applyMsg(raw, c.ed.Doc()); err != nil {
		t.Fatal(err)
	}
	return c
}

func siteIDOf(t *testing.T, env Envelope) string {
	var sp SyncPayload
	if err := json.Unmarshal(env.Payload, &sp); err != nil {
		t.Fatal(err)
	}
	return sp.SiteID
}

// send turns editor operations into ordinary protocol messages.
func (c *undoClient) send(ops ...editor.Op) {
	c.t.Helper()
	for _, op := range ops {
		var raw []byte
		var err error
		switch {
		case op.Insert != nil:
			raw, err = encode(MsgInsert, toInsertPayload(*op.Insert))
			c.sent[MsgInsert]++
		case op.Delete != nil:
			raw, err = encode(MsgDelete, DeletePayload{ID: toWireID(op.Delete.ID)})
			c.sent[MsgDelete]++
		}
		if err != nil {
			c.t.Fatal(err)
		}
		if err := c.conn.WriteMessage(websocket.TextMessage, raw); err != nil {
			c.t.Fatal(err)
		}
	}
}

func (c *undoClient) typeText(index int, s string) {
	c.t.Helper()
	for i, ch := range []rune(s) {
		op, err := c.ed.Insert(index+i, ch)
		if err != nil {
			c.t.Fatal(err)
		}
		c.send(editor.Op{Insert: &op})
	}
}

func (c *undoClient) undo() {
	c.t.Helper()
	ops, err := c.ed.Undo()
	if err != nil {
		c.t.Fatal(err)
	}
	c.send(ops...)
}

func (c *undoClient) redo() {
	c.t.Helper()
	ops, err := c.ed.Redo()
	if err != nil {
		c.t.Fatal(err)
	}
	c.send(ops...)
}

// pump applies everything the server has sent so far.
func (c *undoClient) pump() {
	for {
		select {
		case raw := <-c.in:
			env, _ := decode(raw)
			if env.Type == MsgError {
				c.t.Fatalf("%s: the server rejected an operation: %s", c.label, raw)
			}
			if err := applyMsg(raw, c.ed.Doc()); err != nil {
				c.t.Fatalf("%s: %v", c.label, err)
			}
		default:
			return
		}
	}
}

// settle waits until the server's document and every editor agree.
func settle(t *testing.T, hub *Hub, clients ...*undoClient) string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		for _, c := range clients {
			c.pump()
		}
		want := hub.doc.String()
		agree := true
		for _, c := range clients {
			if c.ed.Text() != want {
				agree = false
			}
		}
		if agree {
			time.Sleep(20 * time.Millisecond) // let any straggling message arrive, then re-check once
			for _, c := range clients {
				c.pump()
			}
			if hub.doc.String() == want && clients[0].ed.Text() == want && clients[len(clients)-1].ed.Text() == want {
				return want
			}
		}
		if time.Now().After(deadline) {
			for _, c := range clients {
				t.Logf("%s: %q", c.label, c.ed.Text())
			}
			t.Fatalf("editors and server did not converge (server has %q)", hub.doc.String())
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestUndoRedoThroughARealServerNeedsNoNewServerLogic(t *testing.T) {
	mgr := NewHubManager(10)
	srv := NewServer(mgr)
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", srv.ServeWS)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"

	a := newUndoClient(t, wsURL, "undo-e2e", "A")
	b := newUndoClient(t, wsURL, "undo-e2e", "B")
	hub, err := mgr.Get("undo-e2e")
	if err != nil {
		t.Fatal(err)
	}

	expect := func(want string, why string) {
		t.Helper()
		if got := settle(t, hub, a, b); got != want {
			t.Fatalf("%s: text = %q, want %q", why, got, want)
		}
	}

	a.typeText(0, "hello world")
	expect("hello world", "A types")

	// A deletes "world" as ONE undo step; B concurrently types "!" at the end.
	a.ed.BeginGroup()
	for i := 0; i < 5; i++ {
		op, _ := a.ed.Delete(6)
		a.send(editor.Op{Delete: &op})
	}
	a.ed.EndGroup()
	b.typeText(11, "!")
	expect("hello !", "A deletes a word while B types")

	a.undo() // restores the deleted word as fresh inserts
	expect("hello world!", "A undoes the deletion; B's '!' is untouched")

	b.undo() // B's undo reverses only B's own typing
	expect("hello world", "B undoes its '!' (selective undo)")

	a.redo() // deletes the word again
	expect("hello ", "A redoes the deletion")

	a.typeText(6, "?") // a fresh edit
	if a.ed.CanRedo() {
		t.Fatal("a fresh edit must clear the redo stack")
	}
	expect("hello ?", "A types '?'")
	a.undo()
	expect("hello ", "A undoes '?'")
	a.undo() // undo the word deletion again
	expect("hello world", "A undoes the deletion once more")

	// The point of the stage: everything went over the wire as ordinary
	// insert and delete messages. No undo-specific message exists.
	for _, c := range []*undoClient{a, b} {
		for typ := range c.sent {
			if typ != MsgInsert && typ != MsgDelete {
				t.Fatalf("%s sent a %q message; undo/redo must use only insert and delete", c.label, typ)
			}
		}
	}
	if a.sent[MsgInsert] == 0 || a.sent[MsgDelete] == 0 {
		t.Fatalf("A sent %v: expected both kinds", a.sent)
	}
}
