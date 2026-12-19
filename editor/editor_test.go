package editor

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/jagapathi20/weave/crdt"
)

// ---- helpers --------------------------------------------------------------------------------

func typeText(t *testing.T, e *Editor, index int, s string) {
	t.Helper()
	for i, ch := range []rune(s) {
		if _, err := e.Insert(index+i, ch); err != nil {
			t.Fatal(err)
		}
	}
}

func mustUndo(t *testing.T, e *Editor) []Op {
	t.Helper()
	ops, err := e.Undo()
	if err != nil {
		t.Fatal(err)
	}
	return ops
}

func mustRedo(t *testing.T, e *Editor) []Op {
	t.Helper()
	ops, err := e.Redo()
	if err != nil {
		t.Fatal(err)
	}
	return ops
}

func expectText(t *testing.T, e *Editor, want string) {
	t.Helper()
	if got := e.Text(); got != want {
		t.Fatalf("text = %q, want %q", got, want)
	}
}

// checkEditor verifies the bookkeeping of the history records.
func checkEditor(t *testing.T, e *Editor, where string) {
	t.Helper()
	uses := map[*character]int{}
	for _, stack := range [][]entry{e.undo, e.redo} {
		seen := map[uint64]bool{}
		var prev uint64
		for i, en := range stack {
			uses[en.ch]++
			if i > 0 && en.group != prev && seen[en.group] {
				t.Fatalf("%s: group %d is not contiguous in its stack", where, en.group)
			}
			seen[en.group] = true
			prev = en.group
			if _, _, ok := e.doc.Lookup(en.ch.id); !ok {
				t.Fatalf("%s: a history entry points at unknown element %v", where, en.ch.id)
			}
		}
	}
	for c, n := range uses {
		if c.uses != n {
			t.Fatalf("%s: character %v says %d uses but %d entries refer to it", where, c.id, c.uses, n)
		}
		if e.known[c.id] != c {
			t.Fatalf("%s: character %v is referenced by history but not registered under its current id", where, c.id)
		}
	}
	for id, c := range e.known {
		if c.id != id {
			t.Fatalf("%s: registered under %v but its id is %v", where, id, c.id)
		}
		if uses[c] == 0 {
			t.Fatalf("%s: character %v is registered but no history refers to it (leak)", where, id)
		}
	}
}

// ---- single user ---------------------------------------------------------------------------

func TestUndoAndRedoTyping(t *testing.T) {
	e := New("a")
	typeText(t, e, 0, "abc")

	for _, want := range []string{"ab", "a", ""} {
		if ops := mustUndo(t, e); len(ops) != 1 || ops[0].Delete == nil {
			t.Fatalf("undoing typing must send ONE delete, got %+v", ops)
		}
		expectText(t, e, want)
	}
	if ops := mustUndo(t, e); len(ops) != 0 {
		t.Fatal("undo with an empty history must do nothing")
	}
	for _, want := range []string{"a", "ab", "abc"} {
		if ops := mustRedo(t, e); len(ops) != 1 || ops[0].Insert == nil {
			t.Fatalf("redoing typing must send ONE (fresh) insert, got %+v", ops)
		}
		expectText(t, e, want)
	}
	if ops := mustRedo(t, e); len(ops) != 0 {
		t.Fatal("redo with nothing to redo must do nothing")
	}
	checkEditor(t, e, "typing")
}

func TestUndoDeleteRestoresTheCharacterWhereItWas(t *testing.T) {
	e := New("a")
	typeText(t, e, 0, "hello")
	e.Delete(1) // the 'e'
	expectText(t, e, "hllo")

	ops := mustUndo(t, e)
	if len(ops) != 1 || ops[0].Insert == nil {
		t.Fatalf("undoing a delete must send an INSERT (never an un-delete), got %+v", ops)
	}
	expectText(t, e, "hello")
	mustRedo(t, e)
	expectText(t, e, "hllo")
	checkEditor(t, e, "restore")
}

// Anchoring a restored character at its ORIGINAL left origin would put it in the
// wrong place when text was typed after that anchor in the meantime.
func TestRestoreIsExactEvenWhenTextWasTypedAfterTheAnchor(t *testing.T) {
	e := New("a")
	typeText(t, e, 0, "CT") // T is anchored after C
	e.Insert(1, 'X')        // X is typed after C too: "CXT"
	expectText(t, e, "CXT")
	e.Delete(2) // delete T
	expectText(t, e, "CX")

	mustUndo(t, e)
	expectText(t, e, "CXT") // not "CTX"
	checkEditor(t, e, "exact restore")
}

// The identity problem: after a character is deleted and restored, it is a NEW
// element. Older history entries about it must follow the new element.
func TestHistoryFollowsACharacterThatWasRestored(t *testing.T) {
	e := New("a")
	steps := []struct {
		do   func()
		want string
	}{
		{func() { e.Insert(0, 'b') }, "b"},
		{func() { e.Delete(0) }, ""},
		{func() { mustUndo(t, e) }, "b"}, // restored: a NEW element
		{func() { mustUndo(t, e) }, ""},  // undoes the TYPING: must remove the restored 'b'
		{func() { mustRedo(t, e) }, "b"}, // typing again
		{func() { mustRedo(t, e) }, ""},  // the deletion again
		{func() { mustUndo(t, e) }, "b"},
	}
	for i, s := range steps {
		s.do()
		if got := e.Text(); got != s.want {
			t.Fatalf("step %d: text = %q, want %q (history lost track of the restored character)", i, got, s.want)
		}
		checkEditor(t, e, fmt.Sprintf("step %d", i))
	}
}

func TestFreshEditClearsRedoButKeepsUndo(t *testing.T) {
	e := New("a")
	typeText(t, e, 0, "ab")
	mustUndo(t, e)
	if !e.CanRedo() {
		t.Fatal("expected something to redo")
	}
	e.Insert(1, 'X') // a fresh edit
	if e.CanRedo() {
		t.Fatal("a fresh edit must clear the redo stack")
	}
	if !e.CanUndo() {
		t.Fatal("a fresh edit must NOT clear the undo stack")
	}
	expectText(t, e, "aX")
	mustUndo(t, e)
	mustUndo(t, e)
	expectText(t, e, "")
	checkEditor(t, e, "fresh edit")
}

func TestGroupsAreOneUndoStep(t *testing.T) {
	e := New("a")
	e.BeginGroup()
	typeText(t, e, 0, "hello")
	e.EndGroup()
	e.Insert(5, '!')
	expectText(t, e, "hello!")

	mustUndo(t, e) // the '!' alone
	expectText(t, e, "hello")
	if ops := mustUndo(t, e); len(ops) != 5 { // the whole word in ONE step
		t.Fatalf("undoing the group sent %d operations, want 5", len(ops))
	}
	expectText(t, e, "")

	if ops := mustRedo(t, e); len(ops) != 5 {
		t.Fatalf("redoing the group sent %d operations, want 5", len(ops))
	}
	expectText(t, e, "hello") // restored IN ORDER, although every letter is a new element
	checkEditor(t, e, "groups")
}

func TestUndoOfADeletedSelectionRestoresItInOrder(t *testing.T) {
	e := New("a")
	typeText(t, e, 0, "say hello world")
	e.BeginGroup()
	for i := 0; i < 5; i++ { // select and delete "hello"
		e.Delete(4)
	}
	e.EndGroup()
	expectText(t, e, "say  world")

	mustUndo(t, e)
	expectText(t, e, "say hello world")
	mustRedo(t, e)
	expectText(t, e, "say  world")
	mustUndo(t, e)
	expectText(t, e, "say hello world")
	checkEditor(t, e, "selection")
}

func TestHistoryLimitDropsTheOldestAndFreesMemory(t *testing.T) {
	e := New("a", WithMaxHistory(5))
	typeText(t, e, 0, "abcdefghij")
	if len(e.undo) != 5 {
		t.Fatalf("history holds %d entries, want 5", len(e.undo))
	}
	if len(e.known) != 5 {
		t.Fatalf("%d characters are tracked, want 5: dropped entries must release their records", len(e.known))
	}
	for i := 0; i < 20; i++ {
		mustUndo(t, e)
	}
	expectText(t, e, "abcde") // only the last five could be undone
	checkEditor(t, e, "limit")
}

func TestUndoingEverythingThenRedoingEverything(t *testing.T) {
	e := New("a")
	typeText(t, e, 0, "hello world")
	e.Delete(5)
	typeText(t, e, 5, ", big")
	e.Delete(0)
	final := e.Text()

	for e.CanUndo() {
		mustUndo(t, e)
	}
	expectText(t, e, "")
	for e.CanRedo() {
		mustRedo(t, e)
	}
	expectText(t, e, final)
	checkEditor(t, e, "all the way")
}

// ---- the property test: a single user's history behaves like a linear history of text states

func TestSingleUserHistoryMatchesALinearModel(t *testing.T) {
	letters := []rune("abcdefgh éü世")
	for seed := int64(0); seed < 300; seed++ {
		rng := rand.New(rand.NewSource(seed))
		e := New("a")

		// the model: texts only
		var undoStates, redoStates []string
		cur := ""

		for step := 0; step < 150; step++ {
			rs := []rune(cur)
			switch r := rng.Intn(100); {
			case r < 40: // insert anywhere
				i := rng.Intn(len(rs) + 1)
				ch := letters[rng.Intn(len(letters))]
				if _, err := e.Insert(i, ch); err != nil {
					t.Fatalf("seed %d: %v", seed, err)
				}
				undoStates = append(undoStates, cur)
				redoStates = nil
				cur = string(append(append(append([]rune(nil), rs[:i]...), ch), rs[i:]...))
			case r < 60: // delete anywhere
				if len(rs) == 0 {
					continue
				}
				i := rng.Intn(len(rs))
				if _, err := e.Delete(i); err != nil {
					t.Fatalf("seed %d: %v", seed, err)
				}
				undoStates = append(undoStates, cur)
				redoStates = nil
				cur = string(append(append([]rune(nil), rs[:i]...), rs[i+1:]...))
			case r < 80: // undo
				ops := mustUndo(t, e)
				if len(undoStates) == 0 {
					if len(ops) != 0 {
						t.Fatalf("seed %d: undo with empty history sent %d ops", seed, len(ops))
					}
					continue
				}
				redoStates = append(redoStates, cur)
				cur = undoStates[len(undoStates)-1]
				undoStates = undoStates[:len(undoStates)-1]
			default: // redo
				ops := mustRedo(t, e)
				if len(redoStates) == 0 {
					if len(ops) != 0 {
						t.Fatalf("seed %d: redo with nothing to redo sent %d ops", seed, len(ops))
					}
					continue
				}
				undoStates = append(undoStates, cur)
				cur = redoStates[len(redoStates)-1]
				redoStates = redoStates[:len(redoStates)-1]
			}
			if e.Text() != cur {
				t.Fatalf("seed %d step %d: editor %q, model %q", seed, step, e.Text(), cur)
			}
			if step%10 == 0 {
				checkEditor(t, e, fmt.Sprintf("seed %d step %d", seed, step))
			}
		}
		checkEditor(t, e, fmt.Sprintf("seed %d end", seed))
	}
}

// ---- several users --------------------------------------------------------------------------

// network delivers operations between editors, only when their dependencies are present.
type network struct {
	t       *testing.T
	editors []*Editor
	pending [][]Op // per recipient
	rng     *rand.Rand
}

func newNetwork(t *testing.T, seed int64, sites ...string) *network {
	n := &network{t: t, rng: rand.New(rand.NewSource(seed)), pending: make([][]Op, len(sites))}
	for _, s := range sites {
		n.editors = append(n.editors, New(s))
	}
	return n
}

func (n *network) broadcast(from int, ops ...Op) {
	for j := range n.editors {
		if j != from {
			n.pending[j] = append(n.pending[j], ops...)
		}
	}
}

func dependency(op Op) crdt.ID {
	if op.Insert != nil {
		return op.Insert.LeftOrigin
	}
	return op.Delete.ID
}

func ready(e *Editor, op Op) bool {
	dep := dependency(op)
	if dep == crdt.StartOfDocument() {
		return true
	}
	_, _, ok := e.Doc().Lookup(dep)
	return ok
}

// deliverOne applies one random deliverable operation at recipient j.
func (n *network) deliverOne(j int) bool {
	var idx []int
	for k, op := range n.pending[j] {
		if ready(n.editors[j], op) {
			idx = append(idx, k)
		}
	}
	if len(idx) == 0 {
		return false
	}
	k := idx[n.rng.Intn(len(idx))]
	op := n.pending[j][k]
	n.pending[j] = append(n.pending[j][:k], n.pending[j][k+1:]...)
	if err := n.editors[j].ApplyRemote(op); err != nil {
		n.t.Fatalf("deliver: %v", err)
	}
	return true
}

func (n *network) drain() {
	for j := range n.editors {
		for n.deliverOne(j) {
		}
	}
	// a delivery can unblock another one at an editor processed earlier
	for again := true; again; {
		again = false
		for j := range n.editors {
			for n.deliverOne(j) {
				again = true
			}
		}
	}
}

func (n *network) assertConverged(where string) {
	n.t.Helper()
	want := n.editors[0].Text()
	for i, e := range n.editors {
		if e.Text() != want {
			n.t.Fatalf("%s: editor %d has %q but editor 0 has %q", where, i, e.Text(), want)
		}
		a, ad := e.Doc().Snapshot()
		b, bd := n.editors[0].Doc().Snapshot()
		if fmt.Sprint(a, ad) != fmt.Sprint(b, bd) {
			n.t.Fatalf("%s: editor %d diverged structurally", where, i)
		}
	}
}

// do a local edit at editor i and broadcast the resulting ops
func (n *network) insert(i, index int, ch rune) {
	op, err := n.editors[i].Insert(index, ch)
	if err != nil {
		n.t.Fatal(err)
	}
	n.broadcast(i, Op{Insert: &op})
}
func (n *network) del(i, index int) {
	op, err := n.editors[i].Delete(index)
	if err != nil {
		n.t.Fatal(err)
	}
	n.broadcast(i, Op{Delete: &op})
}
func (n *network) undo(i int) bool {
	ops := mustUndo(n.t, n.editors[i])
	n.broadcast(i, ops...)
	return len(ops) > 0
}
func (n *network) redo(i int) bool {
	ops := mustRedo(n.t, n.editors[i])
	n.broadcast(i, ops...)
	return len(ops) > 0
}
func (n *network) typeText(i, index int, s string) {
	for k, ch := range []rune(s) {
		n.insert(i, index+k, ch)
	}
}

func TestUndoIsSelective(t *testing.T) {
	n := newNetwork(t, 1, "A", "B")
	a, b := n.editors[0], n.editors[1]

	n.typeText(0, 0, "ac")
	n.drain()
	n.insert(1, 1, 'b') // B types between A's characters
	n.drain()
	expectText(t, a, "abc")

	n.undo(0) // A's LAST edit was typing 'c'; B's 'b' must survive
	n.drain()
	expectText(t, a, "ab")
	expectText(t, b, "ab")

	n.undo(1) // B's undo removes B's own 'b'
	n.drain()
	expectText(t, a, "a")
	n.assertConverged("selective")
}

// Undoing a step whose effect other people already produced does nothing and is skipped.
func TestUndoSkipsStepsThatAreAlreadyInEffect(t *testing.T) {
	n := newNetwork(t, 2, "A", "B")
	a := n.editors[0]

	n.typeText(0, 0, "ab")
	n.drain()
	n.del(1, 1) // B deletes the 'b' that A typed
	n.drain()
	expectText(t, a, "a")

	if !n.undo(0) { // A's last step (typing 'b') is moot: skipped; the step before it (typing 'a') is undone
		t.Fatal("expected the undo to find a step with an effect")
	}
	n.drain()
	expectText(t, a, "")
	if n.undo(0) {
		t.Fatal("the history is exhausted: undo must do nothing")
	}
	n.assertConverged("skip")
}

// A deleted character that someone else ALSO deleted comes back when its deletion is undone.
func TestUndoOfADeleteRecreatesTheCharacterEvenIfOthersDeletedItToo(t *testing.T) {
	n := newNetwork(t, 3, "A", "B")
	a := n.editors[0]
	n.typeText(0, 0, "xyz")
	n.drain()

	n.del(0, 1) // both delete 'y' concurrently
	n.del(1, 1)
	n.drain()
	expectText(t, a, "xz")

	n.undo(0)
	n.drain()
	expectText(t, a, "xyz")
	n.assertConverged("double delete")
}

// A concurrent insert at the very spot where a deletion is undone: replicas must converge.
func TestUndoDeleteWithAConcurrentInsertAtTheSameSpot(t *testing.T) {
	for seed := int64(0); seed < 6; seed++ {
		n := newNetwork(t, seed, "A", "B")
		n.typeText(0, 0, "ac")
		n.drain()
		n.del(0, 1)         // A deletes 'c'
		n.insert(1, 1, 'Z') // B types between 'a' and 'c' at the same time
		n.drain()
		n.undo(0)
		n.drain()
		n.assertConverged(fmt.Sprintf("seed %d", seed))
		text := n.editors[0].Text()
		if len([]rune(text)) != 3 || !containsAll(text, "a", "Z", "c") {
			t.Fatalf("seed %d: %q should contain a, Z and the restored c", seed, text)
		}
	}
}

func containsAll(s string, parts ...string) bool {
	for _, p := range parts {
		found := false
		for _, r := range s {
			if string(r) == p {
				found = true
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// Random sessions with several users editing, undoing and redoing concurrently,
// delivered in random (but causally valid) order. Everything must converge,
// and every user's history bookkeeping must stay consistent.
func TestManyUsersConvergeWithUndoAndRedo(t *testing.T) {
	letters := []rune("abcdefghij")
	for seed := int64(0); seed < 150; seed++ {
		n := newNetwork(t, seed, "A", "B", "C")
		rng := rand.New(rand.NewSource(seed + 1000))
		for step := 0; step < 120; step++ {
			i := rng.Intn(3)
			for rng.Intn(3) == 0 && n.deliverOne(i) { // sometimes catch up first
			}
			e := n.editors[i]
			length := len([]rune(e.Text()))
			switch r := rng.Intn(100); {
			case r < 40:
				n.insert(i, rng.Intn(length+1), letters[rng.Intn(len(letters))])
			case r < 55:
				if length > 0 {
					n.del(i, rng.Intn(length))
				}
			case r < 80:
				n.undo(i)
			case r < 92:
				n.redo(i)
			default:
				n.deliverOne(i)
			}
			if step%30 == 0 {
				checkEditor(t, e, fmt.Sprintf("seed %d step %d", seed, step))
			}
		}
		n.drain()
		n.assertConverged(fmt.Sprintf("seed %d", seed))
		for i, e := range n.editors {
			checkEditor(t, e, fmt.Sprintf("seed %d final editor %d", seed, i))
		}
	}
}

// The text outcome of a group does not depend on the order its operations are
// applied in (each restored character goes after its own tombstone), but the
// order of the operations SENT is observable by everyone else: typing disappears
// from the right and reappears from the left, like a real editor.
func TestGroupOperationsAreSentInNaturalOrder(t *testing.T) {
	e := New("a")
	e.BeginGroup()
	var typed []crdt.InsertOp
	for i, ch := range []rune("abc") {
		op, _ := e.Insert(i, ch)
		typed = append(typed, op)
	}
	e.EndGroup()

	undone := mustUndo(t, e)
	if len(undone) != 3 {
		t.Fatalf("%d ops", len(undone))
	}
	for i, want := range []crdt.ID{typed[2].ID, typed[1].ID, typed[0].ID} { // newest first
		if undone[i].Delete == nil || undone[i].Delete.ID != want {
			t.Fatalf("undo op %d deletes %+v, want the delete of %v (newest first)", i, undone[i].Delete, want)
		}
	}

	redone := mustRedo(t, e)
	if len(redone) != 3 {
		t.Fatalf("%d ops", len(redone))
	}
	for i, want := range []rune("abc") { // oldest first
		if redone[i].Insert == nil || redone[i].Insert.Value != want {
			t.Fatalf("redo op %d inserts %+v, want %q (oldest first)", i, redone[i].Insert, want)
		}
	}
}
