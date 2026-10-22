package crdt

// Document.elements needs to be append-only —
// once an Element is written into that slice, nothing may ever mutate it
// again — because that's the only thing that makes it safe to hand a bare
// slice reference to a background goroutine (the async snapshot/encode
// pattern) without holding d.mu for the whole time that goroutine reads
// it. Go's append semantics already guarantee old readers of a slice stay
// safe even after a later append reallocates the backing array; that
// guarantee only holds if nothing mutates a slot THAT'S ALREADY BEEN
// HANDED OUT. A Deleted bool field on Element being flipped in place would
// violate that immediately.
//
// A plain Go map does NOT have the slice's "old readers stay safe"
// property — concurrent map read + write is unsafe (can panic the whole
// process, not just corrupt data like a slice race might). So unlike
// elements, the tombstone set is NEVER handed out as a live reference.
// Callers who need to read it from outside Document's own lock (i.e. the
// persistence layer, in the same goroutine hand-off pattern) must go
// through snapshotTombstones(), which returns a fresh copy taken while
// still holding the lock — copying is only safe cheap here because it's
// bounded by the number of DELETIONS, not the document's total size,
// which is the same "small inline cost is acceptable" tradeoff
type tombstoneSet map[ID]struct{}

func (t tombstoneSet) mark(id ID) {
	t[id] = struct{}{}
}

func (t tombstoneSet) isDeleted(id ID) bool {
	_, ok := t[id]
	return ok
}

func (t tombstoneSet) snapshotCopy() tombstoneSet {
	cp := make(tombstoneSet, len(t))
	for id := range t {
		cp[id] = struct{}{}
	}
	return cp
}
