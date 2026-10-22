package crdt

// Snapshot returns the document's full internal state, in CRDT order
// (document order, tombstones included), one InsertOp per CHARACTER.
// This exists for one purpose: bootstrapping a newly-connected client, and
// persisting the document.
//
// The runs are expanded back into per-character ops, so everything that
// consumes snapshots (the WebSocket sync message, the storage codec) sees
// exactly the character-level state it always did. Rebuilding a document by
// applying these ops in order re-forms the runs automatically.
func (d *Document) Snapshot() (ops []InsertOp, deleted []ID) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	ops = make([]InsertOp, 0, d.chars)
	for r := d.head.next; r != nil; r = r.next {
		for i, ch := range r.text {
			left := r.left
			if i > 0 {
				left = r.charID(i - 1)
			}
			ops = append(ops, InsertOp{ID: r.charID(i), Value: ch, LeftOrigin: left})
			if r.dead.get(i) {
				deleted = append(deleted, r.charID(i))
			}
		}
	}
	return ops, deleted
}