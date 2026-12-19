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
//
// It is O(characters). A goroutine that owns the document and must stay
// responsive (the hub) should call Freeze, which is cheap, and expand the
// result elsewhere.
func (d *Document) Snapshot() (ops []InsertOp, deleted []ID) {
	return d.Freeze().Snapshot()
}
