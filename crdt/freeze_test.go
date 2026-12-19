package crdt

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
)

// buildMixed types text, then splits runs and flips bits so the document has
// many runs and tombstones, mirroring every operation into the character-level oracle.
func buildMixed(t *testing.T, seed int64, n int) (*Document, *charDocument) {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))
	d, o := NewDocument("a"), newCharDocument("a")
	var ids []ID
	anchor := StartOfDocument()
	for i := 0; i < n; i++ {
		if len(ids) > 0 && rng.Intn(8) == 0 { // jump: splits a run
			anchor = ids[rng.Intn(len(ids))]
		}
		op, err := d.LocalInsert(anchor, rune('a'+rng.Intn(26)))
		if err != nil {
			t.Fatal(err)
		}
		if err := o.ApplyRemoteInsert(op); err != nil {
			t.Fatal(err)
		}
		anchor = op.ID
		ids = append(ids, op.ID)
		if rng.Intn(6) == 0 { // delete: flips a bit
			victim := ids[rng.Intn(len(ids))]
			dop, _ := d.LocalDelete(victim)
			o.ApplyRemoteDelete(dop)
		}
	}
	return d, o
}

func TestFrozenSnapshotEqualsTheCharacterLevelOracle(t *testing.T) {
	for seed := int64(0); seed < 30; seed++ {
		d, o := buildMixed(t, seed, 400)
		f := d.Freeze()
		gotOps, gotDel := f.Snapshot()
		wantOps, wantDel := o.Snapshot()
		if fmt.Sprint(gotOps, gotDel) != fmt.Sprint(wantOps, wantDel) {
			t.Fatalf("seed %d: frozen snapshot differs from the oracle", seed)
		}
		if st := f.Stats(); st != d.Stats() {
			t.Fatalf("seed %d: frozen stats %+v != document stats %+v", seed, st, d.Stats())
		}
	}
}

// A frozen view must not change when the document is edited afterwards.
func TestFrozenViewIgnoresLaterEdits(t *testing.T) {
	d, o := buildMixed(t, 7, 500)
	f := d.Freeze()
	wantOps, wantDel := o.Snapshot()
	want := fmt.Sprint(wantOps, wantDel)

	// keep editing the LIVE document: appends, splits, deletes
	rng := rand.New(rand.NewSource(99))
	ids, _ := d.Snapshot()
	for i := 0; i < 2000; i++ {
		switch rng.Intn(3) {
		case 0: // continue typing at the end of the document
			d.LocalInsert(ids[len(ids)-1].ID, 'z')
		case 1: // insert in the middle (split)
			d.LocalInsert(ids[rng.Intn(len(ids))].ID, 'm')
		default:
			d.LocalDelete(ids[rng.Intn(len(ids))].ID)
		}
	}
	gotOps, gotDel := f.Snapshot()
	if fmt.Sprint(gotOps, gotDel) != want {
		t.Fatal("a frozen view changed after the document was edited")
	}
}

// The safety argument in freeze.go, tested for real: readers expand OLD frozen
// views on other goroutines while the owner keeps editing, with the race detector
// watching every memory access. Each reader also checks its view against the
// state recorded at the instant it was frozen.
func TestFrozenViewsAreSafeToReadWhileTheDocumentIsEdited(t *testing.T) {
	d, _ := buildMixed(t, 3, 300)
	rng := rand.New(rand.NewSource(5))

	type frozenCase struct {
		f    *Frozen
		want string
	}
	cases := make(chan frozenCase, 64)
	var readers sync.WaitGroup
	for r := 0; r < 4; r++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for c := range cases {
				for k := 0; k < 3; k++ { // read the same view repeatedly, concurrently with edits
					ops, del := c.f.Snapshot()
					if fmt.Sprint(ops, del) != c.want {
						t.Error("a frozen view changed while being read")
						return
					}
				}
			}
		}()
	}

	for step := 0; step < 400; step++ {
		f := d.Freeze()
		ops, del := f.Snapshot() // expected value, computed on the owner goroutine at freeze time
		cases <- frozenCase{f: f, want: fmt.Sprint(ops, del)}

		// the owner keeps mutating the live document
		live, _ := d.Snapshot()
		for k := 0; k < 3; k++ {
			switch rng.Intn(3) {
			case 0:
				d.LocalInsert(live[len(live)-1].ID, rune('a'+rng.Intn(26)))
			case 1:
				d.LocalInsert(live[rng.Intn(len(live))].ID, 'm')
			default:
				d.LocalDelete(live[rng.Intn(len(live))].ID)
			}
		}
	}
	close(cases)
	readers.Wait()
}

func TestFreezeIsProportionalToRunsNotCharacters(t *testing.T) {
	d := buildTyped(200_000) // one run
	if st := d.Freeze().Stats(); st.Runs != 1 || st.Chars != 200_000 {
		t.Fatalf("stats = %+v", st)
	}
}

func BenchmarkFreezeVsSnapshot(b *testing.B) {
	d := buildTyped(100_000)
	ops, _ := d.Snapshot()
	rng := rand.New(rand.NewSource(1))
	for k := 0; k < 2000; k++ { // fragment into ~4,000 runs
		d.LocalInsert(ops[rng.Intn(len(ops))].ID, 'X')
	}
	b.Run("Freeze", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			d.Freeze()
		}
	})
	b.Run("Snapshot", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			d.Snapshot()
		}
	})
}
