package crdt

// Snapshot returns the document's full internal state, in CRDT order
// This exists for one purpose: bootstrapping a newly-connected client.

func (d *Document) Snapshot() (ops []InsertOp, deleted []ID) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	ops = make([]InsertOp, 0, len(d.index) - 1) // index also holds the sentinel
	for e := d.head.next; e != nil; e = e.next {
		ops = append(ops, InsertOp{ID: e.ID, Value: e.Value, LeftOrigin: e.LeftOrigin})
		if e.Deleted {
			deleted = append(deleted, e.ID)
		}
	}
	return ops, deleted
}
