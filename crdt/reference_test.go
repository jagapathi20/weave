// reference_test.go: the ORIGINAL slice-based implementation (Phase 2), kept
// ONLY as a test oracle. The differential test checks that the new linked-list
// RGA produces exactly the same element order as this code on random
// concurrent histories. It is not used by production code.

package crdt

import (
	"fmt"
	"sync"
)

// Element is one character in the document, including tombstones. Production
// code no longer stores characters one by one (it stores RUNS); this type
// exists for the character-level oracles used by the tests.
type Element struct {
	ID         ID
	Value      rune
	Deleted    bool
	LeftOrigin ID
	next       *Element // used by the linked-list oracle (charlist_test.go)
}

// refDocument is one replica of a collaboratively-edited text.
// Every replica (one per connected client, conceptually) has its own refDocument with its own siteID
// Applying the same set of ops — in ANY order, ANY number of
// times — must leave every replica with an identical final string.
type refDocument struct {
	mu       sync.RWMutex
	siteID   string
	counter  uint64
	elements []Element
}

func newRefDocument(siteID string) *refDocument {
	return &refDocument{siteID: siteID}
}

// indexOf finds the slice index of the element with the given ID.
func (d *refDocument) indexOf(id ID) (int, bool) {
	if id == rootID {
		return -1, true
	}
	for i, e := range d.elements {
		if e.ID == id {
			return i, true
		}
	}
	return 0, false
}

// integrate finds the correct insertion index for a new element anchored
// just after leftIdx, resolving concurrent-insert ties deterministically.
func (d *refDocument) integrate(leftIdx int, newID ID) int {
	i := leftIdx + 1
	for i < len(d.elements) {
		cur := d.elements[i]
		curLeftIdx, ok := d.indexOf(cur.LeftOrigin)
		if !ok {
			break
		}
		if curLeftIdx < leftIdx {
			break
		}
		if curLeftIdx == leftIdx {
			if cur.ID.Less(newID) {
				break
			}
			i++
			continue
		}
		i++
	}
	return i
}

// LocalInsert inserts value immediately after the character with ID
// leftID.  Returns the InsertOp to broadcast to other replicas.
func (d *refDocument) LocalInsert(leftID ID, value rune) (InsertOp, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	leftIdx, ok := d.indexOf(leftID)
	if !ok {
		return InsertOp{}, fmt.Errorf("crdt: unknown left anchor %v", leftID)
	}

	d.counter++
	newID := ID{Counter: d.counter, SiteID: d.siteID}

	idx := d.integrate(leftIdx, newID)
	elem := Element{ID: newID, Value: value, LeftOrigin: leftID}
	d.elements = append(d.elements, Element{})
	copy(d.elements[idx+1:], d.elements[idx:])
	d.elements[idx] = elem

	return InsertOp{ID: newID, Value: value, LeftOrigin: leftID}, nil
}

// ApplyRemoteInsert merges an insert received from another replica.
// Idempotent: applying the same op twice is a safe no-op.
func (d *refDocument) ApplyRemoteInsert(op InsertOp) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if _, exists := d.indexOf(op.ID); exists {
		return nil
	}

	if op.ID.Counter > d.counter {
		d.counter = op.ID.Counter
	}

	leftIdx, ok := d.indexOf(op.LeftOrigin)
	if !ok {
		return fmt.Errorf("crdt: cannot apply insert %v, left origin %v not found (out-of-order delivery not supported yet)", op.ID, op.LeftOrigin)
	}

	idx := d.integrate(leftIdx, op.ID)
	elem := Element{ID: op.ID, Value: op.Value, LeftOrigin: op.LeftOrigin}
	d.elements = append(d.elements, Element{})
	copy(d.elements[idx+1:], d.elements[idx:])
	d.elements[idx] = elem

	return nil
}

// LocalDelete marks the character with the given ID as deleted. We keep a
// tombstone (Deleted: true) rather than actually removing the element,
// because other replicas' LeftOrigin references may still point at this
// ID — removing it would break their ability to resolve insertion order
// for any future concurrent insert anchored here.
func (d *refDocument) LocalDelete(id ID) (DeleteOp, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	idx, ok := d.indexOf(id)
	if !ok || idx < 0 {
		return DeleteOp{}, fmt.Errorf("crdt: cannot delete unknown id %v", id)
	}
	d.elements[idx].Deleted = true
	return DeleteOp{ID: id}, nil
}

// ApplyRemoteDelete merges a delete received from another replica.
// Idempotent
func (d *refDocument) ApplyRemoteDelete(op DeleteOp) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	idx, ok := d.indexOf(op.ID)
	if !ok {
		return fmt.Errorf("crdt: cannot apply delete for unknown id %v (out-of-order delivery not supported yet)", op.ID)
	}
	d.elements[idx].Deleted = true
	return nil
}

func (d *refDocument) String() string {
	d.mu.RLock()
	defer d.mu.RUnlock()

	runes := make([]rune, 0, len(d.elements))
	for _, e := range d.elements {
		if !e.Deleted {
			runes = append(runes, e.Value)
		}
	}
	return string(runes)
}

// IDAt returns the ID of the visible (non-deleted) character at the given
// 0-based visible-text index. Useful for translating a cursor position in
// the rendered text back into a CRDT anchor for the next LocalInsert /
// LocalDelete. Returns StartOfDocument() for index -1 (cursor at the very
// start).
func (d *refDocument) IDAt(visibleIndex int) (ID, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	if visibleIndex < 0 {
		return rootID, nil
	}

	count := -1
	for _, e := range d.elements {
		if e.Deleted {
			continue
		}
		count++
		if count == visibleIndex {
			return e.ID, nil
		}
	}
	return ID{}, fmt.Errorf("crdt: visible index %d out of range", visibleIndex)
}

// Snapshot (reference copy of the Phase 3 method, for comparison only).
func (d *refDocument) Snapshot() (ops []InsertOp, deleted []ID) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	for _, e := range d.elements {
		ops = append(ops, InsertOp{ID: e.ID, Value: e.Value, LeftOrigin: e.LeftOrigin})
		if e.Deleted {
			deleted = append(deleted, e.ID)
		}
	}
	return ops, deleted
}
