package crdt

import (
	"fmt"
	"math/rand"
	"testing"
)

// anyOp is either an insert or a delete travelling between replicas.
type anyOp struct {
	ins *InsertOp
	del *DeleteOp
}

func (d *Document) hasID(id ID) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if id == rootID {
		return true
	}
	_, _, ok := d.find(id)
	return ok
}

func (o anyOp) dependency() ID {
	if o.ins != nil {
		return o.ins.LeftOrigin
	}
	return o.del.ID
}

// TestEquivalenceWithReference runs random concurrent editing sessions over
// several sites. Every op is applied to BOTH the new linked-list Document and
// the old slice-based reference, in the same (random but causally valid)
// order, and the resulting element order must be identical everywhere.
func TestEquivalenceWithReference(t *testing.T) {
	for seed := int64(0); seed < 300; seed++ {
		runEquivalence(t, seed, 4, 120)
	}
}

func runEquivalence(t *testing.T, seed int64, sites, steps int) {
	rng := rand.New(rand.NewSource(seed))
	news := make([]*Document, sites)
	refs := make([]*refDocument, sites)
	pending := make([][]anyOp, sites) // ops not yet delivered to site i
	for i := range news {
		id := fmt.Sprintf("s%d", i)
		news[i], refs[i] = NewDocument(id), newRefDocument(id)
	}

	deliverOne := func(i int) bool {
		var ready []int
		for k, op := range pending[i] {
			if news[i].hasID(op.dependency()) {
				ready = append(ready, k)
			}
		}
		if len(ready) == 0 {
			return false
		}
		k := ready[rng.Intn(len(ready))]
		op := pending[i][k]
		pending[i] = append(pending[i][:k], pending[i][k+1:]...)
		if op.ins != nil {
			if err := news[i].ApplyRemoteInsert(*op.ins); err != nil {
				t.Fatalf("seed %d: new insert: %v", seed, err)
			}
			if err := refs[i].ApplyRemoteInsert(*op.ins); err != nil {
				t.Fatalf("seed %d: ref insert: %v", seed, err)
			}
		} else {
			if err := news[i].ApplyRemoteDelete(*op.del); err != nil {
				t.Fatalf("seed %d: new delete: %v", seed, err)
			}
			if err := refs[i].ApplyRemoteDelete(*op.del); err != nil {
				t.Fatalf("seed %d: ref delete: %v", seed, err)
			}
		}
		return true
	}

	broadcast := func(from int, op anyOp) {
		for j := range pending {
			if j != from {
				pending[j] = append(pending[j], op)
			}
		}
	}

	for step := 0; step < steps; step++ {
		i := rng.Intn(sites)
		for rng.Intn(3) > 0 && deliverOne(i) { // sometimes catch up first
		}
		ops, _ := news[i].Snapshot()
		visible := news[i].String()
		if len(visible) > 0 && rng.Intn(4) == 0 {
			idx := rng.Intn(len(visible))
			id, _ := news[i].IDAt(idx)
			op, _ := news[i].LocalDelete(id)
			refs[i].ApplyRemoteDelete(op)
			broadcast(i, anyOp{del: &op})
			continue
		}
		anchor := StartOfDocument()
		if len(ops) > 0 && rng.Intn(5) != 0 {
			anchor = ops[rng.Intn(len(ops))].ID // any element, tombstones included
		}
		op, err := news[i].LocalInsert(anchor, rune('a'+rng.Intn(26)))
		if err != nil {
			t.Fatalf("seed %d: local insert: %v", seed, err)
		}
		if err := refs[i].ApplyRemoteInsert(op); err != nil {
			t.Fatalf("seed %d: ref local insert: %v", seed, err)
		}
		broadcast(i, anyOp{ins: &op})
	}

	for i := range news { // drain everything
		for deliverOne(i) {
		}
	}

	wantOps, wantDel := refs[0].Snapshot()
	for i := range news {
		gotOps, gotDel := news[i].Snapshot()
		if fmt.Sprint(gotOps) != fmt.Sprint(wantOps) || fmt.Sprint(gotDel) != fmt.Sprint(wantDel) {
			t.Fatalf("seed %d: site %d diverges from reference", seed, i)
		}
		rOps, _ := refs[i].Snapshot()
		if fmt.Sprint(rOps) != fmt.Sprint(wantOps) {
			t.Fatalf("seed %d: reference replicas diverged (test bug)", seed)
		}
	}
}
