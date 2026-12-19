package ws

import (
	"testing"
	"time"

	"github.com/jagapathi20/weave/crdt"
)

// A character that is not valid Unicode (for example a lone surrogate) would
// corrupt stored snapshots, so the document refuses it and the sender is told.
func TestInvalidCharacterIsRejectedAndSenderIsTold(t *testing.T) {
	h := startHub(t, crdt.NewDocument("server"))
	c := newTestClient(h, "w")
	h.register <- c
	recv(t, c) // the initial sync

	bad := crdt.InsertOp{ID: crdt.ID{Counter: 1, SiteID: "w"}, Value: 0xD800, LeftOrigin: crdt.StartOfDocument()}
	h.insertIn <- insertRequest{from: c, op: bad}

	env := recv(t, c)
	if env.Type != MsgError {
		t.Fatalf("sender got %s, want an error message", env.Type)
	}

	good := crdt.InsertOp{ID: crdt.ID{Counter: 2, SiteID: "w"}, Value: 'o', LeftOrigin: crdt.StartOfDocument()}
	h.insertIn <- insertRequest{from: c, op: good}
	deadline := time.Now().Add(2 * time.Second)
	for h.doc.String() != "o" {
		if time.Now().After(deadline) {
			t.Fatalf("a valid insert after the rejected one did not apply; document is %q", h.doc.String())
		}
		time.Sleep(time.Millisecond)
	}
}
