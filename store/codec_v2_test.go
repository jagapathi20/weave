package store

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/jagapathi20/weave/crdt"
)

// encodeV1 is the original one-record-per-character encoder, kept to prove
// that snapshots written by the previous version still load.
func encodeV1(ops []crdt.InsertOp, deleted []crdt.ID) []byte {
	dead := map[crdt.ID]struct{}{}
	for _, id := range deleted {
		dead[id] = struct{}{}
	}
	f := file{Version: 1}
	for _, op := range ops {
		_, d := dead[op.ID]
		f.Elements = append(f.Elements, element{
			C: op.ID.Counter, S: op.ID.SiteID, V: op.Value,
			LC: op.LeftOrigin.Counter, LS: op.LeftOrigin.SiteID, D: d,
		})
	}
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	json.NewEncoder(zw).Encode(&f)
	zw.Close()
	return buf.Bytes()
}

func rawFile(t *testing.T, data []byte) file {
	t.Helper()
	zr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	var f file
	if err := json.NewDecoder(zr).Decode(&f); err != nil {
		t.Fatal(err)
	}
	return f
}

func gz(t *testing.T, f file) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if err := json.NewEncoder(zw).Encode(&f); err != nil {
		t.Fatal(err)
	}
	zw.Close()
	return buf.Bytes()
}

func typed(n int) *crdt.Document {
	d := crdt.NewDocument("s1")
	anchor := crdt.StartOfDocument()
	for i := 0; i < n; i++ {
		op, _ := d.LocalInsert(anchor, rune('a'+i%26))
		anchor = op.ID
	}
	return d
}

func TestEncodeWritesRunsNotCharacters(t *testing.T) {
	d := typed(5000)
	ops, del := d.Snapshot()
	data, err := Encode(ops, del)
	if err != nil {
		t.Fatal(err)
	}
	f := rawFile(t, data)
	if f.Version != 2 || len(f.Elements) != 0 || len(f.Runs) != 1 {
		t.Fatalf("version=%d elements=%d runs=%d, want version 2 with ONE run for 5000 typed characters", f.Version, len(f.Elements), len(f.Runs))
	}
	if len(f.Runs[0].T) != 5000 {
		t.Fatalf("run text has %d bytes, want 5000", len(f.Runs[0].T))
	}
}

func TestDeletedOffsetsAreStoredAsRanges(t *testing.T) {
	d := typed(10)
	ops, _ := d.Snapshot()
	for _, i := range []int{1, 2, 3, 7, 8} {
		d.LocalDelete(ops[i].ID)
	}
	snapOps, snapDel := d.Snapshot()
	data, _ := Encode(snapOps, snapDel)

	f := rawFile(t, data)
	if len(f.Runs) != 1 || fmt.Sprint(f.Runs[0].D) != "[1 4 7 9]" {
		t.Fatalf("runs=%d deleted=%v, want one run with ranges [1 4 7 9]", len(f.Runs), f.Runs[0].D)
	}
	gotOps, gotDel, err := Decode(data)
	if err != nil || fmt.Sprint(gotOps) != fmt.Sprint(snapOps) || fmt.Sprint(gotDel) != fmt.Sprint(snapDel) {
		t.Fatalf("round trip differs: err=%v", err)
	}
}

// A document whose runs were split by concurrent edits becomes several records
// and still round-trips exactly.
func TestSplitAndMultiSiteDocumentsRoundTrip(t *testing.T) {
	a := crdt.NewDocument("a")
	var ops []crdt.InsertOp
	anchor := crdt.StartOfDocument()
	for _, ch := range "hello world" {
		op, _ := a.LocalInsert(anchor, ch)
		anchor = op.ID
		ops = append(ops, op)
	}
	b := crdt.NewDocument("b")
	for _, op := range ops {
		b.ApplyRemoteInsert(op)
	}
	b.LocalInsert(ops[4].ID, ',') // splits the run at "hello"
	a.LocalInsert(ops[4].ID, '!') // concurrent sibling from another site

	for _, d := range []*crdt.Document{a, b} {
		snapOps, snapDel := d.Snapshot()
		data, err := Encode(snapOps, snapDel)
		if err != nil {
			t.Fatal(err)
		}
		gotOps, gotDel, err := Decode(data)
		if err != nil || fmt.Sprint(gotOps) != fmt.Sprint(snapOps) || fmt.Sprint(gotDel) != fmt.Sprint(snapDel) {
			t.Fatalf("round trip differs: %v", err)
		}
		if f := rawFile(t, data); len(f.Runs) < 3 {
			t.Fatalf("a split document should need several runs, got %d", len(f.Runs))
		}
	}
}

func TestVersion1SnapshotsStillLoad(t *testing.T) {
	src := randomDoc(t, 3, 400)
	ops, del := src.Snapshot()

	gotOps, gotDel, err := Decode(encodeV1(ops, del))
	if err != nil {
		t.Fatal(err)
	}
	dst := crdt.NewDocument("x")
	for _, op := range gotOps {
		if err := dst.ApplyRemoteInsert(op); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range gotDel {
		dst.ApplyRemoteDelete(crdt.DeleteOp{ID: id})
	}
	if dst.String() != src.String() {
		t.Fatal("a version-1 snapshot no longer loads to the same document")
	}
	a, ad := src.Snapshot()
	b, bd := dst.Snapshot()
	if fmt.Sprint(a, ad) != fmt.Sprint(b, bd) {
		t.Fatal("version-1 snapshot loaded into a different internal state")
	}
}

func TestDecodeRejectsMalformedVersion2(t *testing.T) {
	cases := map[string]file{
		"empty run":            {Version: 2, Runs: []runRec{{C: 1, S: "a", T: ""}}},
		"odd deleted list":     {Version: 2, Runs: []runRec{{C: 1, S: "a", T: "abc", D: []int{1}}}},
		"range past the end":   {Version: 2, Runs: []runRec{{C: 1, S: "a", T: "abc", D: []int{1, 9}}}},
		"empty range":          {Version: 2, Runs: []runRec{{C: 1, S: "a", T: "abc", D: []int{2, 2}}}},
		"overlapping ranges":   {Version: 2, Runs: []runRec{{C: 1, S: "a", T: "abcdef", D: []int{1, 4, 3, 5}}}},
		"negative offset":      {Version: 2, Runs: []runRec{{C: 1, S: "a", T: "abc", D: []int{-1, 1}}}},
		"counter overflow":     {Version: 2, Runs: []runRec{{C: ^uint64(0) - 1, S: "a", T: "abcdef"}}},
		"counter near the max": {Version: 2, Runs: []runRec{{C: maxCounter - 2, S: "a", T: "abcdef"}}},
		"future version":       {Version: 3},
	}
	for name, f := range cases {
		if _, _, err := Decode(gz(t, f)); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestEncodeRejectsInvalidCharacters(t *testing.T) {
	ops := []crdt.InsertOp{{ID: crdt.ID{Counter: 1, SiteID: "a"}, Value: 0xD800, LeftOrigin: crdt.StartOfDocument()}}
	if _, err := Encode(ops, nil); err == nil {
		t.Fatal("a lone surrogate would be silently corrupted by JSON; Encode must refuse it")
	}
}

func TestVersion2IsMuchSmallerThanVersion1(t *testing.T) {
	d := typed(30_000)
	ops, del := d.Snapshot()
	v2, _ := Encode(ops, del)
	v1 := encodeV1(ops, del)
	t.Logf("30,000 typed characters: version 1 = %d bytes, version 2 = %d bytes (%.0fx smaller)", len(v1), len(v2), float64(len(v1))/float64(len(v2)))
	if len(v2)*5 > len(v1) {
		t.Fatalf("version 2 (%d bytes) is not at least 5x smaller than version 1 (%d bytes)", len(v2), len(v1))
	}
}

// The codec must serialize faithfully whatever it is given. Two elements with
// consecutive ids but DIFFERENT left origins must not be merged into one run (a
// merged run would silently rewrite the second element's origin).
func TestEncodeDoesNotMergeOpsWithDifferentOrigins(t *testing.T) {
	a := crdt.ID{Counter: 1, SiteID: "s"}
	b := crdt.ID{Counter: 2, SiteID: "s"}
	ops := []crdt.InsertOp{
		{ID: a, Value: 'x', LeftOrigin: crdt.StartOfDocument()},
		{ID: b, Value: 'y', LeftOrigin: crdt.StartOfDocument()}, // consecutive id, but NOT anchored to a
	}
	data, err := Encode(ops, nil)
	if err != nil {
		t.Fatal(err)
	}
	if f := rawFile(t, data); len(f.Runs) != 2 {
		t.Fatalf("%d runs, want 2: the origins differ, so they cannot be one run", len(f.Runs))
	}
	got, _, err := Decode(data)
	if err != nil || fmt.Sprint(got) != fmt.Sprint(ops) {
		t.Fatalf("round trip changed the ops: %v\n got  %v\n want %v", err, got, ops)
	}
}
