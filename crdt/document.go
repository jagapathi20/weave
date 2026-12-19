package crdt

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"unicode/utf8"
)

// maxCounter bounds accepted Lamport counters so that "counter + length" can
// never overflow a uint64, whatever a client sends.
const maxCounter = uint64(1) << 62

// run is a contiguous stretch of characters typed by one site. It is the unit
// of storage, replacing one-object-per-character:
//
//	run{id: {c, s}, text: "hello"}   means the characters
//	  'h' = {c,   s}   left origin = run.left
//	  'e' = {c+1, s}   left origin = {c,   s}
//	  'l' = {c+2, s}   left origin = {c+1, s}   ...
//
// Every character keeps its OWN identity ({counter+i, site}), and every
// character after the first has the previous character as its left origin. So a
// run is only a compact way of storing what the character-level RGA would store
// as separate elements: same IDs, same origins, same order, same final text.
//
// Why this is worth it: ordinary typing is a long sequence of insertions each
// anchored to the previous character, so it collapses into ONE run no matter
// how many characters it contains.
type run struct {
	id   ID     // ID of the first character
	left ID     // left origin of the first character
	text []rune // all characters, deleted ones included
	dead bitmap // bit i set => text[i] is deleted (a tombstone)
	live int    // number of characters not deleted
	next *run
}

func (r *run) charID(i int) ID { return ID{Counter: r.id.Counter + uint64(i), SiteID: r.id.SiteID} }
func (r *run) lastID() ID      { return r.charID(len(r.text) - 1) }

// Document is one replica of a collaboratively-edited text.
// Every replica (one per connected client, conceptually) has its own Document with its own siteID
// Applying the same set of ops, in ANY order, ANY number of times, must leave
// every replica with an identical final string.
//
// Internally, two structures kept in sync:
//
//	head -> run1 -> run2 -> run3 -> nil     the ORDER (singly linked list of runs)
//	bySite: site -> runs sorted by counter  the LOOKUP: which run holds a given character ID
//
// head is a sentinel run with no characters, standing for "left of everything".
type Document struct {
	mu      sync.RWMutex
	siteID  string
	counter uint64
	head    *run
	bySite  map[string][]*run
	chars   int // total characters, deleted ones included
	deleted int // how many of them are deleted
}

func NewDocument(siteID string) *Document {
	return &Document{
		siteID: siteID,
		head:   &run{id: rootID},
		bySite: make(map[string][]*run),
	}
}

// Stats describes the size of the internal representation.
type Stats struct {
	Runs    int // runs (the unit of storage)
	Chars   int // characters, deleted ones included
	Deleted int // characters that are deleted
}

func (d *Document) Stats() Stats {
	d.mu.RLock()
	defer d.mu.RUnlock()
	n := 0
	for r := d.head.next; r != nil; r = r.next {
		n++
	}
	return Stats{Runs: n, Chars: d.chars, Deleted: d.deleted}
}

// find locates the character with the given ID: the run that holds it and its
// offset in that run. O(log runs-of-that-site). Not valid for rootID.
func (d *Document) find(id ID) (r *run, off int, ok bool) {
	runs := d.bySite[id.SiteID]
	// the last run whose first counter is <= id.Counter
	i := sort.Search(len(runs), func(i int) bool { return runs[i].id.Counter > id.Counter }) - 1
	if i < 0 {
		return nil, 0, false
	}
	r = runs[i]
	delta := id.Counter - r.id.Counter
	if delta >= uint64(len(r.text)) {
		return nil, 0, false
	}
	return r, int(delta), true
}

// addToIndex registers a run in its site's sorted list.
func (d *Document) addToIndex(r *run) {
	runs := d.bySite[r.id.SiteID]
	i := sort.Search(len(runs), func(i int) bool { return runs[i].id.Counter > r.id.Counter })
	runs = append(runs, nil)
	copy(runs[i+1:], runs[i:])
	runs[i] = r
	d.bySite[r.id.SiteID] = runs
}

// split cuts r after character k: r keeps characters [0..k] and a NEW run holds
// [k+1..]. No character changes identity, origin, position or deleted state;
// only the grouping changes. It is needed so that something can be linked in
// between character k and character k+1.
//
// Slices: both runs keep sharing the one backing array of characters, but r's
// slice is capped at its length (the three-index slice), so appending to r can
// never overwrite the characters that now belong to the tail run.
func (d *Document) split(r *run, k int) *run {
	n := len(r.text)
	tail := &run{
		id:   r.charID(k + 1),
		left: r.charID(k),
		text: r.text[k+1 : n],
		dead: r.dead.slice(k+1, n),
	}
	tail.live = len(tail.text) - tail.dead.count()

	r.text = r.text[: k+1 : k+1]
	r.dead.truncate(k + 1)
	r.live -= tail.live

	tail.next = r.next
	r.next = tail
	d.addToIndex(tail)
	return tail
}

// insertChar adds one character. It is the single insertion path, for local
// and remote operations alike.
//
// Steps, which are exactly the character-level RGA algorithm:
//  1. find the anchor (the character the new one goes after); if it is in the
//     MIDDLE of a run, split the run there so the anchor ends a run;
//  2. integrate: starting right after the anchor, skip every run whose first
//     ID is GREATER than the new ID, so that concurrent inserts at the same
//     anchor end up sorted by descending ID on every replica;
//  3. if the new character simply continues the run it lands behind (same
//     site, next counter, anchored to that run's last character), append it to
//     that run; otherwise start a new run.
//
// Step 3 is why typing is cheap, and step 1's split (instead of editing the
// run's text in place) is what keeps concurrent inserts into the same run correct.
func (d *Document) insertChar(leftID, id ID, value rune) error {
	var left *run
	if leftID == rootID {
		left = d.head
	} else {
		r, off, ok := d.find(leftID)
		if !ok {
			return fmt.Errorf("crdt: cannot apply insert %v, left origin %v not found (out-of-order delivery not supported yet)", id, leftID)
		}
		if off < len(r.text)-1 {
			d.split(r, off)
		}
		left = r
	}

	prev := left
	for prev.next != nil && id.Less(prev.next.id) {
		prev = prev.next
	}

	if prev == left && left != d.head &&
		id.SiteID == left.id.SiteID &&
		id.Counter == left.id.Counter+uint64(len(left.text)) &&
		leftID == left.lastID() {
		left.text = append(left.text, value)
		left.live++
		d.chars++
		return nil
	}

	nr := &run{id: id, left: leftID, text: []rune{value}, live: 1}
	nr.next = prev.next
	prev.next = nr
	d.addToIndex(nr)
	d.chars++
	return nil
}

var (
	// ErrInvalidRune: the value is not a valid Unicode code point (for example a
	// lone surrogate). Storing it would corrupt snapshots, which are text.
	ErrInvalidRune = errors.New("crdt: invalid rune")
	// ErrCounterRange: the Lamport counter is outside the accepted range.
	ErrCounterRange = errors.New("crdt: counter out of range")
)

// LocalInsert inserts value immediately after the character with ID
// leftID.  Returns the InsertOp to broadcast to other replicas.
func (d *Document) LocalInsert(leftID ID, value rune) (InsertOp, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if !utf8.ValidRune(value) {
		return InsertOp{}, fmt.Errorf("%w: %U", ErrInvalidRune, value)
	}
	if leftID != rootID {
		if _, _, ok := d.find(leftID); !ok {
			return InsertOp{}, fmt.Errorf("crdt: unknown left anchor %v", leftID)
		}
	}
	if d.counter >= maxCounter {
		return InsertOp{}, ErrCounterRange
	}

	d.counter++
	newID := ID{Counter: d.counter, SiteID: d.siteID}
	if err := d.insertChar(leftID, newID, value); err != nil {
		return InsertOp{}, err
	}
	return InsertOp{ID: newID, Value: value, LeftOrigin: leftID}, nil
}

// ApplyRemoteInsert merges an insert received from another replica.
// Idempotent: applying the same op twice is a safe no-op.
func (d *Document) ApplyRemoteInsert(op InsertOp) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if !utf8.ValidRune(op.Value) {
		return fmt.Errorf("%w: %U in insert %v", ErrInvalidRune, op.Value, op.ID)
	}
	if op.ID.Counter >= maxCounter {
		return fmt.Errorf("%w: %v", ErrCounterRange, op.ID)
	}
	if _, _, exists := d.find(op.ID); exists {
		return nil
	}

	if op.ID.Counter > d.counter {
		d.counter = op.ID.Counter
	}
	return d.insertChar(op.LeftOrigin, op.ID, op.Value)
}

// LocalDelete marks the character with the given ID as deleted. A deleted
// character stays in the document as a tombstone, because other replicas'
// left-origin references may still point at it.
//
// The deletion is a single bit flip in the run's bitmap: the run is never
// split, copied or edited, and its identity never changes.
func (d *Document) LocalDelete(id ID) (DeleteOp, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if err := d.deleteChar(id); err != nil {
		return DeleteOp{}, fmt.Errorf("crdt: cannot delete unknown id %v", id)
	}
	return DeleteOp{ID: id}, nil
}

// ApplyRemoteDelete merges a delete received from another replica.
// Idempotent.
func (d *Document) ApplyRemoteDelete(op DeleteOp) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if err := d.deleteChar(op.ID); err != nil {
		return fmt.Errorf("crdt: cannot apply delete for unknown id %v (out-of-order delivery not supported yet)", op.ID)
	}
	return nil
}

var errUnknownID = errors.New("unknown id")

func (d *Document) deleteChar(id ID) error {
	if id == rootID {
		return errUnknownID
	}
	r, off, ok := d.find(id)
	if !ok {
		return errUnknownID
	}
	if r.dead.set(off) {
		r.live--
		d.deleted++
	}
	return nil
}

func (d *Document) String() string {
	d.mu.RLock()
	defer d.mu.RUnlock()

	out := make([]rune, 0, d.chars-d.deleted)
	for r := d.head.next; r != nil; r = r.next {
		if r.live == 0 {
			continue
		}
		if r.live == len(r.text) {
			out = append(out, r.text...) // no tombstones: copy the whole run
			continue
		}
		for i, ch := range r.text {
			if !r.dead.get(i) {
				out = append(out, ch)
			}
		}
	}
	return string(out)
}

func StartOfDocument() ID {
	return rootID
}

// IDAt returns the ID of the visible (non-deleted) character at the given
// 0-based visible-text index. Useful for translating a cursor position in
// the rendered text back into a CRDT anchor for the next LocalInsert /
// LocalDelete. Returns StartOfDocument() for index -1 (cursor at the very
// start).
//
// Whole runs are skipped using their live counts, so the cost is
// O(runs + characters in the one run that contains the answer), not O(characters).
func (d *Document) IDAt(visibleIndex int) (ID, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	if visibleIndex < 0 {
		return rootID, nil
	}
	i := visibleIndex
	for r := d.head.next; r != nil; r = r.next {
		if i >= r.live {
			i -= r.live
			continue
		}
		for j := range r.text {
			if r.dead.get(j) {
				continue
			}
			if i == 0 {
				return r.charID(j), nil
			}
			i--
		}
	}
	return ID{}, fmt.Errorf("crdt: visible index %d out of range", visibleIndex)
}
