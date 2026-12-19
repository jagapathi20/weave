package crdt

// Lookup returns what the document knows about one character: its value and
// its left origin (as an InsertOp), and whether it is currently deleted.
// ok is false for an unknown id and for the document root.
//
// A client-side editor needs this to remember what a character was (its value
// and where it was anchored) so that a deletion can later be undone.
func (d *Document) Lookup(id ID) (op InsertOp, deleted bool, ok bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	if id == rootID {
		return InsertOp{}, false, false
	}
	r, off, found := d.find(id)
	if !found {
		return InsertOp{}, false, false
	}
	left := r.left
	if off > 0 {
		left = r.charID(off - 1)
	}
	return InsertOp{ID: id, Value: r.text[off], LeftOrigin: left}, r.dead.get(off), true
}
