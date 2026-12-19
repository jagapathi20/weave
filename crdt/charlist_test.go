package crdt

// charlist_test.go: the Stage 1 implementation (linked list of single-character
// elements + map), kept ONLY as an oracle and as the benchmark baseline for the
// run-based charDocument. It is not used by production code.

import (
	"fmt"
	"sync"
)

// charDocument is one replica of a collaboratively-edited text.
// Every replica (one per connected client, conceptually) has its own charDocument with its own siteID
// Applying the same set of ops — in ANY order, ANY number of
// times — must leave every replica with an identical final string.
//
// Internally the text is two structures kept in sync:
//
//	head -> e1 -> e2 -> e3 -> nil     the ORDER (singly linked list)
//	index: ID -> *Element             the LOOKUP (hash map, O(1) average)
//
// A map has no order and a list has no fast lookup; together they give both.
// head is a sentinel element with ID rootID ("left of everything"), so an
// anchor of rootID resolves through the same index lookup as any other ID.
type charDocument struct {
	mu      sync.RWMutex
	siteID  string
	counter uint64
	head    *Element
	index   map[ID]*Element
}

func newCharDocument(siteID string) *charDocument {
	head := &Element{ID: rootID}
	return &charDocument{
		siteID: siteID,
		head:   head,
		index:  map[ID]*Element{rootID: head},
	}
}

// lookup returns the element with the given ID in O(1) average time.
// It replaces the old O(n) indexOf scan.
func (d *charDocument) lookup(id ID) (*Element, bool) {
	e, ok := d.index[id]
	return e, ok
}

// integrate finds the element AFTER which a new element (with ID newID)
// anchored just after `left` must be linked, resolving concurrent-insert
// ties deterministically.
//
// Rule (classic RGA): starting right after the anchor, keep skipping
// elements whose ID is greater than newID; stop at the first element whose
// ID is smaller. Concurrent inserts at the same anchor therefore end up
// sorted by descending ID on every replica. Elements that were inserted
// "inside" a bigger sibling's subtree have even bigger IDs (a Lamport
// counter always exceeds the counters the inserter had already seen), so
// they are skipped together with that sibling and stay attached to it.
func (d *charDocument) integrate(left *Element, newID ID) *Element {
	prev := left
	for prev.next != nil && newID.Less(prev.next.ID) {
		prev = prev.next
	}
	return prev
}

// linkAfter splices elem into the list right after prev and registers it
// in the index.
func (d *charDocument) linkAfter(prev *Element, elem Element) {
	e := elem // own heap copy; the index and list both point at it
	e.next = prev.next
	prev.next = &e
	d.index[e.ID] = &e
}

// LocalInsert inserts value immediately after the character with ID
// leftID.  Returns the InsertOp to broadcast to other replicas.
func (d *charDocument) LocalInsert(leftID ID, value rune) (InsertOp, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	left, ok := d.lookup(leftID)
	if !ok {
		return InsertOp{}, fmt.Errorf("crdt: unknown left anchor %v", leftID)
	}

	d.counter++
	newID := ID{Counter: d.counter, SiteID: d.siteID}

	prev := d.integrate(left, newID)
	d.linkAfter(prev, Element{ID: newID, Value: value, LeftOrigin: leftID})

	return InsertOp{ID: newID, Value: value, LeftOrigin: leftID}, nil
}

// ApplyRemoteInsert merges an insert received from another replica.
// Idempotent: applying the same op twice is a safe no-op.
func (d *charDocument) ApplyRemoteInsert(op InsertOp) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if _, exists := d.lookup(op.ID); exists {
		return nil
	}

	if op.ID.Counter > d.counter {
		d.counter = op.ID.Counter
	}

	left, ok := d.lookup(op.LeftOrigin)
	if !ok {
		return fmt.Errorf("crdt: cannot apply insert %v, left origin %v not found (out-of-order delivery not supported yet)", op.ID, op.LeftOrigin)
	}

	prev := d.integrate(left, op.ID)
	d.linkAfter(prev, Element{ID: op.ID, Value: op.Value, LeftOrigin: op.LeftOrigin})

	return nil
}

// LocalDelete marks the character with the given ID as deleted. We keep a
// tombstone (Deleted: true) rather than actually removing the element,
// because other replicas' LeftOrigin references may still point at this
// ID — removing it would break their ability to resolve insertion order
// for any future concurrent insert anchored here.
func (d *charDocument) LocalDelete(id ID) (DeleteOp, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	e, ok := d.lookup(id)
	if !ok || id == rootID {
		return DeleteOp{}, fmt.Errorf("crdt: cannot delete unknown id %v", id)
	}
	e.Deleted = true
	return DeleteOp{ID: id}, nil
}

// ApplyRemoteDelete merges a delete received from another replica.
// Idempotent
func (d *charDocument) ApplyRemoteDelete(op DeleteOp) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	e, ok := d.lookup(op.ID)
	if !ok || op.ID == rootID {
		return fmt.Errorf("crdt: cannot apply delete for unknown id %v (out-of-order delivery not supported yet)", op.ID)
	}
	e.Deleted = true
	return nil
}

func (d *charDocument) String() string {
	d.mu.RLock()
	defer d.mu.RUnlock()

	runes := make([]rune, 0, len(d.index))
	for e := d.head.next; e != nil; e = e.next {
		if !e.Deleted {
			runes = append(runes, e.Value)
		}
	}
	return string(runes)
}

// IDAt returns the ID of the visible (non-deleted) character at the given
// 0-based visible-text index. Useful for translating a cursor position in
// the rendered text back into a CRDT anchor for the next LocalInsert /
// LocalDelete. Returns StartOfcharDocument() for index -1 (cursor at the very
// start).
//
// This is still O(n): a visible index is a POSITION, and a linked list has
// no random access. That is fine here because the server never calls it on
// the hot path (ops carry IDs, not positions).
func (d *charDocument) IDAt(visibleIndex int) (ID, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	if visibleIndex < 0 {
		return rootID, nil
	}

	count := -1
	for e := d.head.next; e != nil; e = e.next {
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

// Snapshot returns the document's full internal state, in CRDT order
// This exists for one purpose: bootstrapping a newly-connected client.

func (d *charDocument) Snapshot() (ops []InsertOp, deleted []ID) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	ops = make([]InsertOp, 0, len(d.index)-1) // index also holds the sentinel
	for e := d.head.next; e != nil; e = e.next {
		ops = append(ops, InsertOp{ID: e.ID, Value: e.Value, LeftOrigin: e.LeftOrigin})
		if e.Deleted {
			deleted = append(deleted, e.ID)
		}
	}
	return ops, deleted
}
