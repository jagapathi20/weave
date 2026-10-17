package crdt

// ID uniquely identifies one character insertion, anywhere, forever.
// It's a Lamport-clock pair: Counter increases every time a site performs an
// operation (locally or after observing a remote one), and SiteID breaks
// ties between two sites that happened to pick the same Counter value.
// This gives every ID a total order
type ID struct {
	Counter uint64
	SiteID  string
}

// Less defines the total order over IDs
func (a ID) Less(b ID) bool {
	if a.Counter != b.Counter {
		return a.Counter < b.Counter
	}
	return a.SiteID < b.SiteID
}

// rootID is the sentinel "left of everything" anchor
var rootID = ID{Counter: 0, SiteID: ""}

// Element is one character in the document, including tombstones
type Element struct {
	ID         ID
	Value      rune
	Deleted    bool
	LeftOrigin ID

	// next is the element that follows this one in document order
	// (nil at the end). The document is a singly linked list so that
	// inserting after a known element is O(1) pointer surgery instead of 
	// an O(n) slice shift amd so we never need numeric positions
	next *Element
}

// InsertOp is what gets sent to other replicas when a character is inserted.
type InsertOp struct {
	ID         ID
	Value      rune
	LeftOrigin ID
}

// DeleteOp is what gets sent to other replicas when a character is deleted.
type DeleteOp struct {
	ID ID
}
