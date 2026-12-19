package crdt

import (
	"fmt"
	"math/rand"
	"testing"
)

// ---- structural invariants -----------------------------------------------------

// checkInvariants walks the internal representation and verifies everything
// the implementation relies on. Called after operations in the randomized tests.
func checkInvariants(t *testing.T, d *Document, where string) {
	t.Helper()
	d.mu.RLock()
	defer d.mu.RUnlock()

	inList := map[*run]bool{}
	chars, deleted := 0, 0
	for r := d.head.next; r != nil; r = r.next {
		if inList[r] {
			t.Fatalf("%s: cycle in the run list", where)
		}
		inList[r] = true
		if len(r.text) == 0 {
			t.Fatalf("%s: empty run %v", where, r.id)
		}
		for i := len(r.text); i < len(r.dead)*64; i++ {
			if r.dead.get(i) {
				t.Fatalf("%s: run %v has a deletion bit beyond its length (bit %d)", where, r.id, i)
			}
		}
		dead := r.dead.count()
		if r.live != len(r.text)-dead {
			t.Fatalf("%s: run %v live=%d but %d chars with %d dead", where, r.id, r.live, len(r.text), dead)
		}
		chars += len(r.text)
		deleted += dead
	}
	if chars != d.chars || deleted != d.deleted {
		t.Fatalf("%s: document counts chars=%d deleted=%d, actual %d/%d", where, d.chars, d.deleted, chars, deleted)
	}

	indexed := 0
	for site, runs := range d.bySite {
		for i, r := range runs {
			if r.id.SiteID != site {
				t.Fatalf("%s: run %v indexed under site %q", where, r.id, site)
			}
			if !inList[r] {
				t.Fatalf("%s: indexed run %v is not in the list", where, r.id)
			}
			if i > 0 {
				p := runs[i-1]
				if p.id.Counter+uint64(len(p.text)) > r.id.Counter {
					t.Fatalf("%s: runs %v (len %d) and %v overlap in counter space", where, p.id, len(p.text), r.id)
				}
			}
			indexed++
		}
	}
	if indexed != len(inList) {
		t.Fatalf("%s: %d runs indexed, %d in the list", where, indexed, len(inList))
	}
}

// ---- bitmap ------------------------------------------------------------------------

func TestBitmapAgainstNaive(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for round := 0; round < 300; round++ {
		n := 1 + rng.Intn(300)
		var b bitmap
		naive := make([]bool, n)
		for k := 0; k < rng.Intn(n+1); k++ {
			i := rng.Intn(n)
			changed := b.set(i)
			if changed == naive[i] {
				t.Fatalf("set(%d) reported changed=%v but it was already %v", i, changed, naive[i])
			}
			naive[i] = true
		}
		count := 0
		for i := 0; i < n+70; i++ { // beyond n must read as false
			want := i < n && naive[i]
			if b.get(i) != want {
				t.Fatalf("get(%d) = %v, want %v", i, b.get(i), want)
			}
			if want {
				count++
			}
		}
		if b.count() != count {
			t.Fatalf("count = %d, want %d", b.count(), count)
		}

		from := rng.Intn(n)
		to := from + rng.Intn(n-from+1)
		s := b.slice(from, to)
		for i := 0; i < to-from+70; i++ {
			want := i < to-from && naive[from+i]
			if s.get(i) != want {
				t.Fatalf("slice(%d,%d).get(%d) = %v, want %v", from, to, i, s.get(i), want)
			}
		}

		cut := rng.Intn(n + 1)
		b.truncate(cut)
		for i := 0; i < n+70; i++ {
			want := i < cut && naive[i]
			if b.get(i) != want {
				t.Fatalf("after truncate(%d): get(%d) = %v, want %v", cut, i, b.get(i), want)
			}
		}
	}
}

// ---- scenarios ------------------------------------------------------------------------

func typeFrom(t *testing.T, d *Document, anchor ID, s string) []InsertOp {
	t.Helper()
	var ops []InsertOp
	for _, ch := range s {
		op, err := d.LocalInsert(anchor, ch)
		if err != nil {
			t.Fatal(err)
		}
		anchor = op.ID
		ops = append(ops, op)
	}
	return ops
}

func TestTypingCoalescesIntoOneRun(t *testing.T) {
	d := NewDocument("a")
	typeFrom(t, d, StartOfDocument(), "the quick brown fox jumps over the lazy dog")
	st := d.Stats()
	if st.Runs != 1 || st.Chars != 43 {
		t.Fatalf("stats = %+v, want 1 run of 43 characters", st)
	}
	if d.String() != "the quick brown fox jumps over the lazy dog" {
		t.Fatalf("String = %q", d.String())
	}
	checkInvariants(t, d, "typing")
}

func TestMidRunInsertSplitsTheRunAndKeepsEveryIdentity(t *testing.T) {
	d := NewDocument("a")
	ops := typeFrom(t, d, StartOfDocument(), "hello")
	before, _ := d.Snapshot()

	x, err := d.LocalInsert(ops[1].ID, 'X') // after 'e'
	if err != nil {
		t.Fatal(err)
	}
	if d.String() != "heXllo" {
		t.Fatalf("String = %q, want heXllo", d.String())
	}
	if st := d.Stats(); st.Runs != 3 {
		t.Fatalf("stats = %+v, want 3 runs: [he] [X] [llo]", st)
	}

	// Every original character still has the SAME id and left origin; the
	// split changed only how they are grouped.
	after, _ := d.Snapshot()
	byID := map[ID]InsertOp{}
	for _, op := range after {
		byID[op.ID] = op
	}
	for _, orig := range before {
		if got := byID[orig.ID]; got != orig {
			t.Fatalf("character %v changed: %+v -> %+v", orig.ID, orig, got)
		}
	}
	if byID[x.ID].LeftOrigin != ops[1].ID {
		t.Fatal("the new character must be anchored to 'e'")
	}
	checkInvariants(t, d, "mid-run insert")
}

func TestDeleteIsABitFlipNotASplit(t *testing.T) {
	d := NewDocument("a")
	ops := typeFrom(t, d, StartOfDocument(), "abcdef")

	if _, err := d.LocalDelete(ops[2].ID); err != nil { // 'c', in the middle
		t.Fatal(err)
	}
	if st := d.Stats(); st.Runs != 1 || st.Deleted != 1 || st.Chars != 6 {
		t.Fatalf("stats = %+v: deleting a mid-run character must not split the run", st)
	}
	if d.String() != "abdef" {
		t.Fatalf("String = %q", d.String())
	}
	if _, err := d.LocalDelete(ops[2].ID); err != nil { // idempotent
		t.Fatal(err)
	}
	if st := d.Stats(); st.Deleted != 1 {
		t.Fatalf("deleting twice counted twice: %+v", st)
	}
	if _, del := d.Snapshot(); len(del) != 1 || del[0] != ops[2].ID {
		t.Fatalf("tombstones = %v", del)
	}
	if _, err := d.LocalDelete(StartOfDocument()); err == nil {
		t.Fatal("the document root cannot be deleted")
	}
	if _, err := d.LocalDelete(ID{Counter: 99, SiteID: "nobody"}); err == nil {
		t.Fatal("deleting an unknown id must fail")
	}
	checkInvariants(t, d, "delete")
}

func TestTypingContinuesAfterADeletion(t *testing.T) {
	d := NewDocument("a")
	ops := typeFrom(t, d, StartOfDocument(), "abc")
	d.LocalDelete(ops[2].ID)
	more := typeFrom(t, d, ops[2].ID, "XY") // type after the deleted 'c'
	if d.String() != "abXY" {
		t.Fatalf("String = %q", d.String())
	}
	if st := d.Stats(); st.Runs != 1 {
		t.Fatalf("stats = %+v: continuing after a tombstone should extend the run", st)
	}
	_ = more
	checkInvariants(t, d, "typing after delete")
}

// Three sites; two insert concurrently INTO the middle of a run the third
// typed. Every delivery order must give the same text as the character-level oracle.
func TestConcurrentInsertsIntoOneRunConvergeInEveryOrder(t *testing.T) {
	author := NewDocument("a")
	base := typeFrom(t, author, StartOfDocument(), "abcd")

	mk := func(site string) *Document {
		d := NewDocument(site)
		for _, op := range base {
			if err := d.ApplyRemoteInsert(op); err != nil {
				t.Fatal(err)
			}
		}
		return d
	}
	b, c := mk("b"), mk("c")
	opB, _ := b.LocalInsert(base[1].ID, 'B')  // after 'b'
	opC, _ := c.LocalInsert(base[1].ID, 'C')  // after 'b' as well: concurrent siblings
	opB2, _ := b.LocalInsert(base[2].ID, 'Z') // after 'c' (second split point)
	all := []InsertOp{opB, opC, opB2}

	perms := [][]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}}
	var want string
	for _, p := range perms {
		// The oracle (one element per character) and the run document receive the same ops.
		runDoc, oracle := mk("r"), newCharDocument("o")
		for _, op := range base {
			oracle.ApplyRemoteInsert(op)
		}
		applied := map[int]bool{}
		for len(applied) < len(p) { // respect dependencies: opB2 needs only base chars
			for _, k := range p {
				if applied[k] {
					continue
				}
				if err := runDoc.ApplyRemoteInsert(all[k]); err != nil {
					t.Fatal(err)
				}
				if err := oracle.ApplyRemoteInsert(all[k]); err != nil {
					t.Fatal(err)
				}
				applied[k] = true
			}
		}
		if runDoc.String() != oracle.String() {
			t.Fatalf("order %v: run doc %q != oracle %q", p, runDoc.String(), oracle.String())
		}
		if fmt.Sprint(runDoc.Snapshot()) != fmt.Sprint(oracle.Snapshot()) {
			t.Fatalf("order %v: snapshots differ", p)
		}
		if want == "" {
			want = runDoc.String()
		} else if runDoc.String() != want {
			t.Fatalf("order %v gave %q, but another order gave %q: replicas diverge", p, runDoc.String(), want)
		}
		checkInvariants(t, runDoc, fmt.Sprint(p))
	}
}

// After a split the head run is capped; appending to the tail run must never
// overwrite memory the head run still reads (the classic Go slice-aliasing trap).
func TestSplitDoesNotAliasMemory(t *testing.T) {
	d := NewDocument("a")
	ops := typeFrom(t, d, StartOfDocument(), "abcdef")
	d.LocalInsert(ops[2].ID, 'X') // splits [abc][def], X in between

	d.mu.RLock()
	r, _, _ := d.find(ops[0].ID)
	if cap(r.text) != len(r.text) {
		d.mu.RUnlock()
		t.Fatalf("head run capacity %d != length %d: an append could overwrite the tail's memory", cap(r.text), len(r.text))
	}
	d.mu.RUnlock()

	typeFrom(t, d, ops[5].ID, "123") // grow the TAIL run in place
	if d.String() != "abcXdef123" {
		t.Fatalf("String = %q, want abcXdef123", d.String())
	}
	checkInvariants(t, d, "alias")
}

func TestSnapshotLoadRebuildsRuns(t *testing.T) {
	src := NewDocument("a")
	ops := typeFrom(t, src, StartOfDocument(), "hello world")
	src.LocalInsert(ops[4].ID, ',')
	src.LocalDelete(ops[0].ID)

	snapOps, snapDel := src.Snapshot()
	dst := NewDocument("b")
	for _, op := range snapOps {
		if err := dst.ApplyRemoteInsert(op); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range snapDel {
		if err := dst.ApplyRemoteDelete(DeleteOp{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	if dst.String() != src.String() || fmt.Sprint(dst.Snapshot()) != fmt.Sprint(src.Snapshot()) {
		t.Fatal("document rebuilt from its snapshot differs")
	}
	if a, b := src.Stats(), dst.Stats(); b.Runs > a.Runs {
		t.Fatalf("rebuilding produced MORE runs (%d) than the original (%d)", b.Runs, a.Runs)
	}
	checkInvariants(t, dst, "reload")
}

func TestRejectsInvalidRunesAndCounters(t *testing.T) {
	d := NewDocument("a")
	for _, bad := range []rune{0xD800, 0xDFFF, 0x110000, -1} {
		if _, err := d.LocalInsert(StartOfDocument(), bad); err == nil {
			t.Errorf("LocalInsert accepted invalid rune %U", bad)
		}
		op := InsertOp{ID: ID{Counter: 1, SiteID: "x"}, Value: bad, LeftOrigin: StartOfDocument()}
		if err := d.ApplyRemoteInsert(op); err == nil {
			t.Errorf("ApplyRemoteInsert accepted invalid rune %U", bad)
		}
	}
	huge := InsertOp{ID: ID{Counter: 1 << 63, SiteID: "x"}, Value: 'a', LeftOrigin: StartOfDocument()}
	if err := d.ApplyRemoteInsert(huge); err == nil {
		t.Error("a counter near the uint64 limit must be rejected (it would overflow run arithmetic)")
	}
	if d.String() != "" || d.Stats().Chars != 0 {
		t.Fatal("rejected operations must leave the document untouched")
	}
}

func TestIDAtWorksAcrossRunsAndTombstones(t *testing.T) {
	d := NewDocument("a")
	ops := typeFrom(t, d, StartOfDocument(), "abcdef")
	d.LocalInsert(ops[2].ID, 'X')
	d.LocalDelete(ops[1].ID) // 'b'
	d.LocalDelete(ops[4].ID) // 'e'
	text := []rune(d.String())
	for i, want := range text {
		id, err := d.IDAt(i)
		if err != nil {
			t.Fatal(err)
		}
		r, off, _ := d.find(id)
		if r.text[off] != want {
			t.Fatalf("IDAt(%d) is %q, want %q", i, r.text[off], want)
		}
	}
	if _, err := d.IDAt(len(text)); err == nil {
		t.Fatal("IDAt past the end must fail")
	}
	if id, _ := d.IDAt(-1); id != StartOfDocument() {
		t.Fatal("IDAt(-1) must be the document start")
	}
}

// ---- randomized differential test: typing-heavy history, THREE implementations ---------

var typingRunes = []rune("abcdefghij éü世界")

// useSlice also checks against the original quadratic slice oracle (slow); the
// linked-list oracle is always checked.
func runTypingEquivalence(t *testing.T, seed int64, sites, steps int, useSlice bool) (runs, chars int) {
	rng := rand.New(rand.NewSource(seed))
	news := make([]*Document, sites)
	lists := make([]*charDocument, sites)
	refs := make([]*refDocument, sites)
	pending := make([][]anyOp, sites)
	last := make([]ID, sites) // the last character each site typed (its "cursor")
	for i := range news {
		id := fmt.Sprintf("s%d", i)
		news[i], lists[i], refs[i] = NewDocument(id), newCharDocument(id), newRefDocument(id)
	}

	applyInsert := func(i int, op InsertOp) {
		if err := news[i].ApplyRemoteInsert(op); err != nil {
			t.Fatalf("seed %d: run doc: %v", seed, err)
		}
		if err := lists[i].ApplyRemoteInsert(op); err != nil {
			t.Fatalf("seed %d: list oracle: %v", seed, err)
		}
		if useSlice {
			if err := refs[i].ApplyRemoteInsert(op); err != nil {
				t.Fatalf("seed %d: slice oracle: %v", seed, err)
			}
		}
	}
	applyDelete := func(i int, op DeleteOp) {
		if err := news[i].ApplyRemoteDelete(op); err != nil {
			t.Fatalf("seed %d: run doc delete: %v", seed, err)
		}
		lists[i].ApplyRemoteDelete(op)
		if useSlice {
			refs[i].ApplyRemoteDelete(op)
		}
	}
	broadcast := func(from int, op anyOp) {
		for j := range pending {
			if j != from {
				pending[j] = append(pending[j], op)
			}
		}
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
			applyInsert(i, *op.ins)
		} else {
			applyDelete(i, *op.del)
		}
		return true
	}
	// local insert on the run document, mirrored to both oracles
	typeAfter := func(i int, anchor ID, n int) {
		for k := 0; k < n; k++ {
			op, err := news[i].LocalInsert(anchor, typingRunes[rng.Intn(len(typingRunes))])
			if err != nil {
				t.Fatalf("seed %d: local insert: %v", seed, err)
			}
			lists[i].ApplyRemoteInsert(op)
			if useSlice {
				refs[i].ApplyRemoteInsert(op)
			}
			broadcast(i, anyOp{ins: &op})
			anchor = op.ID
			last[i] = op.ID
		}
	}

	for step := 0; step < steps; step++ {
		i := rng.Intn(sites)
		for rng.Intn(4) == 0 && deliverOne(i) { // sometimes catch up first
		}
		switch r := rng.Intn(100); {
		case r < 50: // keep typing where this site left off: builds runs
			anchor := last[i]
			if anchor != rootID && !news[i].hasID(anchor) {
				anchor = rootID
			}
			typeAfter(i, anchor, 1+rng.Intn(8))
		case r < 70: // jump the cursor to a random character and type there: splits runs
			ops, _ := news[i].Snapshot()
			anchor := StartOfDocument()
			if len(ops) > 0 && rng.Intn(6) != 0 {
				anchor = ops[rng.Intn(len(ops))].ID
			}
			typeAfter(i, anchor, 1+rng.Intn(3))
		case r < 90: // delete a visible character: flips bitmap bits
			if n := len([]rune(news[i].String())); n > 0 {
				id, err := news[i].IDAt(rng.Intn(n))
				if err != nil {
					t.Fatalf("seed %d: IDAt: %v", seed, err)
				}
				op, err := news[i].LocalDelete(id)
				if err != nil {
					t.Fatalf("seed %d: delete: %v", seed, err)
				}
				lists[i].ApplyRemoteDelete(op)
				if useSlice {
					refs[i].ApplyRemoteDelete(op)
				}
				broadcast(i, anyOp{del: &op})
			}
		default:
			deliverOne(i)
		}
		if step%40 == 0 {
			checkInvariants(t, news[i], fmt.Sprintf("seed %d step %d", seed, step))
		}
	}
	for i := range news { // drain everything
		for deliverOne(i) {
		}
	}

	want := fmt.Sprint(lists[0].Snapshot())
	if useSlice {
		want = fmt.Sprint(refs[0].Snapshot())
	}
	for i := range news {
		checkInvariants(t, news[i], fmt.Sprintf("seed %d final site %d", seed, i))
		if got := fmt.Sprint(news[i].Snapshot()); got != want {
			t.Fatalf("seed %d: run document at site %d differs from the oracle", seed, i)
		}
		if got := fmt.Sprint(lists[i].Snapshot()); got != want {
			t.Fatalf("seed %d: the two oracles disagree at site %d (test bug)", seed, i)
		}
		if news[i].String() != lists[i].String() {
			t.Fatalf("seed %d: text differs at site %d: %q vs %q", seed, i, news[i].String(), lists[i].String())
		}
	}
	st := news[0].Stats()
	return st.Runs, st.Chars
}

func TestRunsEquivalentToCharacterLevelUnderTypingHeavyHistories(t *testing.T) {
	totalRuns, totalChars := 0, 0
	for seed := int64(0); seed < 60; seed++ {
		r, c := runTypingEquivalence(t, seed, 4, 120, true)
		totalRuns += r
		totalChars += c
	}
	t.Logf("across all seeds: %d characters stored in %d runs (%.1f characters per run)",
		totalChars, totalRuns, float64(totalChars)/float64(totalRuns))
	if totalRuns*2 > totalChars {
		t.Fatalf("runs (%d) are more than half the characters (%d): coalescing is not happening", totalRuns, totalChars)
	}
}

func TestRunsEquivalentOnLongHistories(t *testing.T) {
	for seed := int64(1000); seed < 1004; seed++ {
		runTypingEquivalence(t, seed, 4, 700, false) // fast oracle only
	}
}
