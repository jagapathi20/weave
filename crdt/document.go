package crdt

import "sync"

// Document is one replica of a collaboratively-edited text.
// Every replica (one per connected client, conceptually) has its own Document with its own siteID
// Applying the same set of ops — in ANY order, ANY number of
// times — must leave every replica with an identical final string.
type Documnet struct {
	mu sync.RWMutex
	siteID string
	counter uint64
	elements []Element
}

func NewDocument(siteID string) *Documnet {
	return &Documnet{siteID: siteID}
}

func (d *Documnet) indexOf(id ID) (int, bool) {
	if id == rootID{
		return -1, true
	}
	for i, e := range d.elements {
		if e.ID == id {
			return i, true
		}
	}
	return 0, false
}

func (d *Documnet) integrate(leftIdx int, newID ID) int {
	i := leftIdx + 1
	for i < len(d.elements) {
		cur := d.elements[i]
		curLeftIdx, ok := d.indexOf(cur.LeftOrigin)
		if !ok {
			break
		}
		if curLeftIdx < leftIdx{
			break
		}
		if curLeftIdx == leftIdx{
			if cur.ID.Less(newID){
				break
			}
			i ++
			continue
		}
	}
}