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

	"github.com/jagapathi20/weave/crdt"
)

const (
	formatVersion = 1

	// Decoding refuses to inflate past this size. A tiny compressed object
	// can expand enormously ("gzip bomb"); we never trust stored bytes blindly.
	maxDecodedBytes = 256 << 20
)

// element is the on-disk shape of one CRDT element. Short JSON keys keep
// snapshots small; gzip then removes the (very repetitive) site ids.
type element struct {
	C  uint64 `json:"c"`           // element id: counter
	S  string `json:"s"`           // element id: site id
	V  rune   `json:"v"`           // the character
	LC uint64 `json:"lc"`          // left origin: counter
	LS string `json:"ls"`          // left origin: site id
	D  bool   `json:"d,omitempty"` // tombstone (deleted)
}

type file struct {
	Version  int       `json:"version"`
	Elements []element `json:"elements"`
}

// Encode serializes a snapshot (as returned by crdt.Document.Snapshot) to
// gzip-compressed JSON. This is CPU-bound work: callers must not run it on
// the hub goroutine.
func Encode(ops []crdt.InsertOp, deleted []crdt.ID) ([]byte, error) {
	dead := make(map[crdt.ID]struct{}, len(deleted))
	for _, id := range deleted {
		dead[id] = struct{}{}
	}

	f := file{Version: formatVersion, Elements: make([]element, 0, len(ops))}
	for _, op := range ops {
		_, isDead := dead[op.ID]
		f.Elements = append(f.Elements, element{
			C: op.ID.Counter, S: op.ID.SiteID,
			V:  op.Value,
			LC: op.LeftOrigin.Counter, LS: op.LeftOrigin.SiteID,
			D: isDead,
		})
	}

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

// Decode is the inverse of Encode. The ops come back in the stored (document)
// order, which is exactly the order Document.ApplyRemoteInsert needs.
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
	if f.Version != formatVersion {
		return nil, nil, fmt.Errorf("store: unsupported snapshot version %d", f.Version)
	}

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
