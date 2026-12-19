package editor

import (
	"encoding/json"
	"fmt"
	"os/exec"
	"testing"

	"github.com/jagapathi20/weave/crdt"
)

// These tests check the JavaScript port in editor/js against this Go
// implementation. They need Node.js and are skipped without it.

func needNode(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed; skipping the JavaScript conformance tests")
	}
}

func TestJavaScriptPortPassesTheConformanceVectors(t *testing.T) {
	needNode(t)
	out, err := exec.Command("node", "js/run_vectors.mjs").CombinedOutput()
	if err != nil {
		t.Fatalf("the JavaScript editor disagrees with the vectors:\n%s", out)
	}
	t.Logf("%s", out)
}

type jsID struct {
	C uint64 `json:"c"`
	S string `json:"s"`
}

type jsOp struct {
	Insert *struct {
		ID    jsID   `json:"id"`
		Value string `json:"value"`
		Left  jsID   `json:"left"`
	} `json:"insert"`
	Delete *struct {
		ID jsID `json:"id"`
	} `json:"delete"`
}

type jsSession struct {
	Seed     int    `json:"seed"`
	Ops      []jsOp `json:"ops"`
	Text     string `json:"text"`
	Elements []struct {
		ID      jsID   `json:"id"`
		Value   string `json:"value"`
		Left    jsID   `json:"left"`
		Deleted bool   `json:"deleted"`
	} `json:"elements"`
}

func toID(j jsID) crdt.ID { return crdt.ID{Counter: j.C, SiteID: j.S} }

// JavaScript replicas run concurrent sessions WITH undo and redo; the Go server's
// CRDT replays every operation and must end up with exactly the same document
// (same elements, same order, same tombstones). This is what guarantees that
// undo, which relies on tombstone anchoring, behaves the same on client and server.
func TestGoServerCRDTReplaysJavaScriptSessionsIdentically(t *testing.T) {
	needNode(t)
	for seed := 1; seed <= 25; seed++ {
		out, err := exec.Command("node", "js/session.mjs", fmt.Sprint(seed)).Output()
		if err != nil {
			t.Fatalf("seed %d: node failed: %v", seed, err)
		}
		var s jsSession
		if err := json.Unmarshal(out, &s); err != nil {
			t.Fatal(err)
		}

		doc := crdt.NewDocument("server")
		for i, op := range s.Ops {
			switch {
			case op.Insert != nil:
				v := []rune(op.Insert.Value)
				if len(v) != 1 {
					t.Fatalf("seed %d op %d: value %q is not one character", seed, i, op.Insert.Value)
				}
				if err := doc.ApplyRemoteInsert(crdt.InsertOp{ID: toID(op.Insert.ID), Value: v[0], LeftOrigin: toID(op.Insert.Left)}); err != nil {
					t.Fatalf("seed %d op %d: %v", seed, i, err)
				}
			case op.Delete != nil:
				if err := doc.ApplyRemoteDelete(crdt.DeleteOp{ID: toID(op.Delete.ID)}); err != nil {
					t.Fatalf("seed %d op %d: %v", seed, i, err)
				}
			}
		}

		if doc.String() != s.Text {
			t.Fatalf("seed %d: Go has %q, JavaScript has %q", seed, doc.String(), s.Text)
		}
		ops, deleted := doc.Snapshot()
		if len(ops) != len(s.Elements) {
			t.Fatalf("seed %d: Go has %d elements, JavaScript %d", seed, len(ops), len(s.Elements))
		}
		dead := map[crdt.ID]bool{}
		for _, id := range deleted {
			dead[id] = true
		}
		for i, el := range s.Elements {
			want := crdt.InsertOp{ID: toID(el.ID), Value: []rune(el.Value)[0], LeftOrigin: toID(el.Left)}
			if ops[i] != want || dead[want.ID] != el.Deleted {
				t.Fatalf("seed %d: element %d differs: Go %+v dead=%v, JavaScript %+v dead=%v", seed, i, ops[i], dead[want.ID], want, el.Deleted)
			}
		}
	}
}
