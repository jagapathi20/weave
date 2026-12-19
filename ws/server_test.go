package ws

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jagapathi20/weave/crdt"
)

func newTestServer(t *testing.T, maxDocs int) (*httptest.Server, string) {
	t.Helper()
	srv := NewServer(NewHubManager(maxDocs))
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", srv.ServeWS)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return ts, "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"
}

// dial connects to doc and returns the connection and the site id the
// server assigned (read from the first message, which must be the sync).
func dial(t *testing.T, wsURL, doc string) (*websocket.Conn, string) {
	t.Helper()
	conn, _, err := websocket.DefaultDialer.Dial(wsURL+"?doc="+doc, nil)
	if err != nil {
		t.Fatalf("dial doc=%s: %v", doc, err)
	}
	t.Cleanup(func() { conn.Close() })
	env := readEnv(t, conn, 2*time.Second)
	if env.Type != MsgSync {
		t.Fatalf("first message = %s, want sync", env.Type)
	}
	var p SyncPayload
	if err := json.Unmarshal(env.Payload, &p); err != nil {
		t.Fatal(err)
	}
	return conn, p.SiteID
}

func readEnv(t *testing.T, conn *websocket.Conn, d time.Duration) Envelope {
	t.Helper()
	conn.SetReadDeadline(time.Now().Add(d))
	_, raw, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	// Clear the deadline. It is absolute and sticky: left in place it would
	// silently kill the connection's NEXT read once the time has passed.
	conn.SetReadDeadline(time.Time{})
	env, err := decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	return env
}

func sendInsert(t *testing.T, conn *websocket.Conn, op crdt.InsertOp) {
	t.Helper()
	raw, err := encode(MsgInsert, toInsertPayload(op))
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, raw); err != nil {
		t.Fatal(err)
	}
}

func TestRoomsAreIsolated(t *testing.T) {
	_, url := newTestServer(t, 10)

	a1, site1 := dial(t, url, "room-a")
	a2, site2 := dial(t, url, "room-a")
	b1, _ := dial(t, url, "room-b")

	if site1 == site2 || site1 == "" {
		t.Fatalf("site ids must be distinct and non-empty: %q %q", site1, site2)
	}

	local := crdt.NewDocument(site1)
	op, _ := local.LocalInsert(crdt.StartOfDocument(), 'Z')
	sendInsert(t, a1, op)

	// Same room: a2 receives it.
	env := readEnv(t, a2, 2*time.Second)
	if env.Type != MsgInsertAck {
		t.Fatalf("room-a peer got %s, want insert_ack", env.Type)
	}
	var p InsertPayload
	json.Unmarshal(env.Payload, &p)
	if p.ID.SiteID != site1 || p.Value != 'Z' {
		t.Fatalf("unexpected payload: %+v", p)
	}

	// Different room: b1 must receive nothing.
	b1.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	if _, raw, err := b1.ReadMessage(); err == nil {
		t.Fatalf("room-b leaked a message from room-a: %s", raw)
	}
}

func TestNewClientInRoomGetsThatRoomsSnapshotOnly(t *testing.T) {
	_, url := newTestServer(t, 10)

	a1, site1 := dial(t, url, "room-a")
	local := crdt.NewDocument(site1)
	op, _ := local.LocalInsert(crdt.StartOfDocument(), 'Q')
	sendInsert(t, a1, op)
	time.Sleep(100 * time.Millisecond) // let the hub apply it

	// A second client joining room-a sees Q in its snapshot...
	conn, err := dialRaw(t, url, "room-a")
	if err != nil {
		t.Fatal(err)
	}
	if n := syncOpCount(t, conn); n != 1 {
		t.Fatalf("room-a snapshot has %d ops, want 1", n)
	}
	// ...a client joining a different room sees an empty document.
	conn2, err := dialRaw(t, url, "room-b")
	if err != nil {
		t.Fatal(err)
	}
	if n := syncOpCount(t, conn2); n != 0 {
		t.Fatalf("room-b snapshot has %d ops, want 0", n)
	}
}

func dialRaw(t *testing.T, wsURL, doc string) (*websocket.Conn, error) {
	conn, _, err := websocket.DefaultDialer.Dial(wsURL+"?doc="+doc, nil)
	if err == nil {
		t.Cleanup(func() { conn.Close() })
	}
	return conn, err
}

func syncOpCount(t *testing.T, conn *websocket.Conn) int {
	env := readEnv(t, conn, 2*time.Second)
	var p SyncPayload
	if err := json.Unmarshal(env.Payload, &p); err != nil || env.Type != MsgSync {
		t.Fatalf("not a sync message: type=%s err=%v", env.Type, err)
	}
	return len(p.Ops)
}

func TestBadRequestsRejectedBeforeUpgrade(t *testing.T) {
	ts, url := newTestServer(t, 1)

	cases := []struct {
		name, query string
	}{
		{"missing doc", ""},
		{"invalid doc", "?doc=a%20b"},
		{"too long", "?doc=" + strings.Repeat("x", 65)},
	}
	for _, c := range cases {
		_, resp, err := websocket.DefaultDialer.Dial(url+c.query, nil)
		if err == nil {
			t.Fatalf("%s: dial unexpectedly succeeded", c.name)
		}
		if resp == nil || resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: status = %v, want 400", c.name, resp)
		}
	}

	// A plain HTTP GET (no upgrade headers) must not create documents.
	resp, err := http.Get(ts.URL + "/ws?doc=sneaky")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("plain GET status = %d, want 400", resp.StatusCode)
	}

	// Capacity is 1: first doc OK, second doc -> 503, first doc still joinable.
	dial(t, url, "only-one")
	_, resp2, err := websocket.DefaultDialer.Dial(url+"?doc=second", nil)
	if err == nil || resp2 == nil || resp2.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("over-capacity: status = %v err = %v, want 503", resp2, err)
	}
	dial(t, url, "only-one")
}
