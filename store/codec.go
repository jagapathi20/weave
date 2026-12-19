// Package store persists document snapshots.
//
// A snapshot is the full CRDT state of one document (every element, including
// tombstones, in document order). It is written periodically by the hub
// that serves the document and read back when a hub is created on an instance.
//
// Layout of the durable copy:
//
//	R2 (S3-compatible object store)  - the durable copy, one object per document
//	Redis                            - a read-through CACHE in front of R2 (never the only copy)
package store

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"unicode/utf8"

	"github.com/jagapathi20/weave/crdt"
)

const (
	// formatVersion is what Encode writes. Decode reads every version up to it.
	//   1: one JSON object per character
	//   2: one JSON object per RUN of consecutively typed characters
	formatVersion = 2

	// Decoding refuses to inflate past this size. A tiny compressed object
	// can expand enormously ("gzip bomb"); we never trust stored bytes blindly.
	maxDecodedBytes = 256 << 20

	// Mirrors the CRDT's own limit on Lamport counters, so that
	// "counter + run length" cannot overflow while expanding a run.
	maxCounter = uint64(1) << 62
)

// element is the version-1 shape of one CRDT element (one character). Short
// JSON keys keep snapshots small; gzip then removes the repetitive site ids.
type element struct {
	C  uint64 `json:"c"`           // element id: counter
	S  string `json:"s"`           // element id: site id
	V  rune   `json:"v"`           // the character
	LC uint64 `json:"lc"`          // left origin: counter
	LS string `json:"ls"`          // left origin: site id
	D  bool   `json:"d,omitempty"` // tombstone (deleted)
}

// runRec is the version-2 shape: a run of characters typed one after another by
// one site. Character i has id {c+i, s}; character 0's left origin is
// {lc, ls}; every later character's left origin is the character before it.
// That is exactly the shape the CRDT itself stores in memory.
type runRec struct {
	C  uint64 `json:"c"`
	S  string `json:"s"`
	T  string `json:"t"`           // the characters, deleted ones included
	LC uint64 `json:"lc"`          // left origin of the FIRST character
	LS string `json:"ls"`          //
	D  []int  `json:"d,omitempty"` // deleted offsets as half-open ranges: [start,end, start,end, ...]
}

type file struct {
	Version  int       `json:"version"`
	Elements []element `json:"elements,omitempty"` // version 1
	Runs     []runRec  `json:"runs,omitempty"`     // version 2
}

// Encode serializes a snapshot (as returned by crdt.Document.Snapshot) to
// gzip-compressed JSON (version 2). Consecutive ops that continue one another
// (same site, next counter, anchored to the previous character) are written as
// ONE run, so a document typed in order is a handful of records however long it is.
// This is CPU-bound work: callers must not run it on the hub goroutine.
func Encode(ops []crdt.InsertOp, deleted []crdt.ID) ([]byte, error) {
	dead := make(map[crdt.ID]struct{}, len(deleted))
	for _, id := range deleted {
		dead[id] = struct{}{}
	}

	f := file{Version: formatVersion}
	var (
		cur     *runRec
		curText []rune
		curLast crdt.ID
		deadOff []int // offsets of deleted characters in the current run
	)
	flush := func() {
		if cur == nil {
			return
		}
		cur.T = string(curText)
		cur.D = rangesOf(deadOff)
		f.Runs = append(f.Runs, *cur)
		cur = nil
	}
	for _, op := range ops {
		if !utf8.ValidRune(op.Value) {
			return nil, fmt.Errorf("store: cannot encode invalid character %U in element %v", op.Value, op.ID)
		}
		continues := cur != nil &&
			op.ID.SiteID == curLast.SiteID &&
			op.ID.Counter == curLast.Counter+1 &&
			op.LeftOrigin == curLast
		if !continues {
			flush()
			cur = &runRec{C: op.ID.Counter, S: op.ID.SiteID, LC: op.LeftOrigin.Counter, LS: op.LeftOrigin.SiteID}
			curText, deadOff = curText[:0], deadOff[:0]
		}
		if _, isDead := dead[op.ID]; isDead {
			deadOff = append(deadOff, len(curText))
		}
		curText = append(curText, op.Value)
		curLast = op.ID
	}
	flush()

	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if err := json.NewEncoder(zw).Encode(&f); err != nil {
		return nil, fmt.Errorf("store: encode: %w", err)
	}
	if err := zw.Close(); err != nil {
		return nil, fmt.Errorf("store: compress: %w", err)
	}
	return buf.Bytes(), nil
}

// rangesOf turns sorted offsets [1,2,3,7,8] into half-open ranges [1,4, 7,9].
func rangesOf(offs []int) []int {
	if len(offs) == 0 {
		return nil
	}
	var out []int
	start, prev := offs[0], offs[0]
	for _, o := range offs[1:] {
		if o == prev+1 {
			prev = o
			continue
		}
		out = append(out, start, prev+1)
		start, prev = o, o
	}
	return append(out, start, prev+1)
}

// Decode is the inverse of Encode and also reads older snapshot versions. The
// ops come back one per CHARACTER, in the stored (document) order, which is
// exactly the order Document.ApplyRemoteInsert needs (and which re-forms the
// runs automatically).
func Decode(data []byte) ([]crdt.InsertOp, []crdt.ID, error) {
	zr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, nil, fmt.Errorf("store: not a gzip snapshot: %w", err)
	}
	defer zr.Close()

	limited := io.LimitReader(zr, maxDecodedBytes+1)
	var f file
	if err := json.NewDecoder(limited).Decode(&f); err != nil {
		return nil, nil, fmt.Errorf("store: decode: %w", err)
	}

	switch f.Version {
	case 1:
		return decodeV1(f)
	case 2:
		return decodeV2(f)
	default:
		return nil, nil, fmt.Errorf("store: unsupported snapshot version %d", f.Version)
	}
}

func decodeV1(f file) ([]crdt.InsertOp, []crdt.ID, error) {
	ops := make([]crdt.InsertOp, 0, len(f.Elements))
	var deleted []crdt.ID
	for _, e := range f.Elements {
		id := crdt.ID{Counter: e.C, SiteID: e.S}
		ops = append(ops, crdt.InsertOp{
			ID:         id,
			Value:      e.V,
			LeftOrigin: crdt.ID{Counter: e.LC, SiteID: e.LS},
		})
		if e.D {
			deleted = append(deleted, id)
		}
	}
	return ops, deleted, nil
}

func decodeV2(f file) ([]crdt.InsertOp, []crdt.ID, error) {
	var ops []crdt.InsertOp
	var deleted []crdt.ID
	for n, r := range f.Runs {
		text := []rune(r.T)
		if len(text) == 0 {
			return nil, nil, fmt.Errorf("store: run %d is empty", n)
		}
		if r.C >= maxCounter || uint64(len(text)) >= maxCounter-r.C {
			return nil, nil, fmt.Errorf("store: run %d has a counter out of range", n)
		}
		if len(r.D)%2 != 0 {
			return nil, nil, fmt.Errorf("store: run %d has a malformed deleted list", n)
		}
		prevEnd := 0
		for k := 0; k < len(r.D); k += 2 {
			start, end := r.D[k], r.D[k+1]
			if start < prevEnd || end <= start || end > len(text) {
				return nil, nil, fmt.Errorf("store: run %d has an invalid deleted range [%d,%d)", n, start, end)
			}
			prevEnd = end
		}

		left := crdt.ID{Counter: r.LC, SiteID: r.LS}
		for i, ch := range text {
			id := crdt.ID{Counter: r.C + uint64(i), SiteID: r.S}
			ops = append(ops, crdt.InsertOp{ID: id, Value: ch, LeftOrigin: left})
			left = id
		}
		for k := 0; k < len(r.D); k += 2 {
			for off := r.D[k]; off < r.D[k+1]; off++ {
				deleted = append(deleted, crdt.ID{Counter: r.C + uint64(off), SiteID: r.S})
			}
		}
	}
	return ops, deleted, nil
}
