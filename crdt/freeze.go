package crdt

// Frozen is an immutable, consistent view of a document at one instant. It is
// what the hub hands to another goroutine so that the expensive work
// (expanding to per-character ops, JSON encoding, compression, uploading) can
// happen OFF the hub goroutine while the hub keeps applying edits.
//
// Freeze itself is cheap: it copies per-run metadata and the deletion
// bitmaps, never the characters, so its cost is O(runs + bitmap words) and not
// O(characters). A document typed in order is ONE run, so freezing it takes
// microseconds however long it is.
//
// Why sharing the character arrays with the live document is safe:
//
//   - Characters are only ever APPENDED to a run. No operation rewrites a
//     character that already exists, so positions [0, len) of a run's array never
//     change after Freeze reads them. A later append writes at index >= len, a
//     different memory location from anything the frozen view reads.
//   - If an append outgrows the array, the live run moves to a NEW array; the
//     frozen view keeps the old one.
//   - A split only re-slices (changes slice headers, which the frozen view has
//     its own copies of).
//   - Deletion bitmaps, in contrast, ARE modified in place (a bit flip), so
//     Freeze copies them. That copy is small: one bit per character.
//
// These claims are checked by a test that mutates the live document
// concurrently with readers of earlier frozen views, under the race detector.
type Frozen struct {
	runs    []frozenRun
	chars   int
	deleted int
}

type frozenRun struct {
	id, left ID
	text     []rune // aliases the live array, read-only, only [0:len) is ever read
	dead     bitmap // private copy
}

// Freeze captures the current state. Cheap; safe to call on the goroutine that
// owns the document, and the result may be used from any goroutine.
func (d *Document) Freeze() *Frozen {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.freeze()
}

func (d *Document) freeze() *Frozen {
	n := 0
	for _, runs := range d.bySite {
		n += len(runs)
	}
	f := &Frozen{chars: d.chars, deleted: d.deleted, runs: make([]frozenRun, 0, n)}
	for r := d.head.next; r != nil; r = r.next {
		fr := frozenRun{id: r.id, left: r.left, text: r.text[:len(r.text):len(r.text)]}
		if len(r.dead) > 0 {
			fr.dead = append(bitmap(nil), r.dead...)
		}
		f.runs = append(f.runs, fr)
	}
	return f
}

// Stats describes the frozen view.
func (f *Frozen) Stats() Stats { return Stats{Runs: len(f.runs), Chars: f.chars, Deleted: f.deleted} }

// Snapshot expands the frozen view into per-character ops in document order
// plus the deleted ids, exactly like Document.Snapshot. This is the O(characters)
// step, which is why it belongs on the goroutine that received the Frozen view.
func (f *Frozen) Snapshot() (ops []InsertOp, deleted []ID) {
	ops = make([]InsertOp, 0, f.chars)
	for _, r := range f.runs {
		for i, ch := range r.text {
			left := r.left
			if i > 0 {
				left = ID{Counter: r.id.Counter + uint64(i-1), SiteID: r.id.SiteID}
			}
			id := ID{Counter: r.id.Counter + uint64(i), SiteID: r.id.SiteID}
			ops = append(ops, InsertOp{ID: id, Value: ch, LeftOrigin: left})
			if r.dead.get(i) {
				deleted = append(deleted, id)
			}
		}
	}
	return ops, deleted
}
