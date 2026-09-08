package crdt

import "testing"

// helper: insert a whole string sequentially at the end of whatever's
// currently visible, returning the ops generated (so a test can replay
// them onto another replica).
func typeString(t *testing.T, doc *Document, s string) []InsertOp {
	t.Helper()
	var ops []InsertOp
	left := StartOfDocument()
	// Find current end of doc as the starting anchor.
	if n := len([]rune(doc.String())); n > 0 {
		id, err := doc.IDAt(n - 1)
		if err != nil {
			t.Fatalf("IDAt: %v", err)
		}
		left = id
	}
	for _, r := range s {
		op, err := doc.LocalInsert(left, r)
		if err != nil {
			t.Fatalf("LocalInsert: %v", err)
		}
		ops = append(ops, op)
		left = op.ID
	}
	return ops
}

func TestSequentialInsertSingleReplica(t *testing.T) {
	doc := NewDocument("site-a")
	typeString(t, doc, "hello")
	if got := doc.String(); got != "hello" {
		t.Fatalf("got %q, want %q", got, "hello")
	}
}

func TestDeleteRemovesFromVisibleText(t *testing.T) {
	doc := NewDocument("site-a")
	typeString(t, doc, "hello")
	id, err := doc.IDAt(0) // 'h'
	if err != nil {
		t.Fatal(err)
	}
	if _, err := doc.LocalDelete(id); err != nil {
		t.Fatal(err)
	}
	if got := doc.String(); got != "ello" {
		t.Fatalf("got %q, want %q", got, "ello")
	}
}

// TestConcurrentInsertConverges is the core CRDT property test: two
// replicas both start from "hi", then concurrently (without seeing each
// other's edit yet) insert different text right after the same character.
// We then cross-apply each other's ops and assert BOTH replicas end up
// with the exact same final string.
func TestConcurrentInsertConverges(t *testing.T) {
	docA := NewDocument("site-a")
	docB := NewDocument("site-b")

	// Both start identical: "hi"
	baseOps := typeString(t, docA, "hi")
	for _, op := range baseOps {
		if err := docB.ApplyRemoteInsert(op); err != nil {
			t.Fatal(err)
		}
	}
	if docA.String() != docB.String() {
		t.Fatalf("replicas diverged before concurrent edits even happened: %q vs %q", docA.String(), docB.String())
	}

	anchor, err := docA.IDAt(1) // the 'i' in "hi"
	if err != nil {
		t.Fatal(err)
	}

	// Concurrently: A inserts "!!!" after 'i', B inserts "???" after 'i'.
	// Neither has seen the other's op yet.
	var opsFromA, opsFromB []InsertOp
	left := anchor
	for _, r := range "!!!" {
		op, err := docA.LocalInsert(left, r)
		if err != nil {
			t.Fatal(err)
		}
		opsFromA = append(opsFromA, op)
		left = op.ID
	}
	left = anchor
	for _, r := range "???" {
		op, err := docB.LocalInsert(left, r)
		if err != nil {
			t.Fatal(err)
		}
		opsFromB = append(opsFromB, op)
		left = op.ID
	}

	// Cross-apply: A receives B's ops, B receives A's ops.
	for _, op := range opsFromB {
		if err := docA.ApplyRemoteInsert(op); err != nil {
			t.Fatal(err)
		}
	}
	for _, op := range opsFromA {
		if err := docB.ApplyRemoteInsert(op); err != nil {
			t.Fatal(err)
		}
	}

	strA, strB := docA.String(), docB.String()
	t.Logf("docA: %q", strA)
	t.Logf("docB: %q", strB)

	if strA != strB {
		t.Fatalf("replicas diverged after cross-applying concurrent ops: A=%q B=%q", strA, strB)
	}
	// Sanity: both original fragments must be present somewhere.
	if !contains(strA, "!!!") || !contains(strA, "???") {
		t.Fatalf("expected both concurrent insertions present, got %q", strA)
	}
}

// TestApplyRemoteInsertIsIdempotent proves that redelivering the same op
// (e.g. a WebSocket retry, or a naive at-least-once broadcast) doesn't
// duplicate characters.
func TestApplyRemoteInsertIsIdempotent(t *testing.T) {
	docA := NewDocument("site-a")
	docB := NewDocument("site-b")

	ops := typeString(t, docA, "abc")
	for _, op := range ops {
		if err := docB.ApplyRemoteInsert(op); err != nil {
			t.Fatal(err)
		}
	}
	// Redeliver the exact same ops again.
	for _, op := range ops {
		if err := docB.ApplyRemoteInsert(op); err != nil {
			t.Fatal(err)
		}
	}

	if got := docB.String(); got != "abc" {
		t.Fatalf("got %q, want %q (duplicate delivery should be a no-op)", got, "abc")
	}
}

// TestThreeWayConvergenceRegardlessOfApplyOrder is the strongest proof:
// three replicas each type something concurrently, then all ops get
// applied to a fourth "observer" replica in three DIFFERENT orders. All
// three orderings must produce the identical final string — that's the
// actual definition of "conflict-free."
func TestThreeWayConvergenceRegardlessOfApplyOrder(t *testing.T) {
	docA := NewDocument("site-a")
	docB := NewDocument("site-b")
	docC := NewDocument("site-c")

	base := typeString(t, docA, "x")
	for _, op := range base {
		docB.ApplyRemoteInsert(op)
		docC.ApplyRemoteInsert(op)
	}
	anchor, _ := docA.IDAt(0)

	mkOps := func(doc *Document, s string) []InsertOp {
		var ops []InsertOp
		left := anchor
		for _, r := range s {
			op, err := doc.LocalInsert(left, r)
			if err != nil {
				t.Fatal(err)
			}
			ops = append(ops, op)
			left = op.ID
		}
		return ops
	}

	opsA := mkOps(docA, "AAA")
	opsB := mkOps(docB, "BBB")
	opsC := mkOps(docC, "CCC")

	allOps := append(append(append([]InsertOp{}, opsA...), opsB...), opsC...)

	applyInOrder := func(order []InsertOp) string {
		d := NewDocument("observer")
		for _, op := range base {
			if err := d.ApplyRemoteInsert(op); err != nil {
				t.Fatal(err)
			}
		}
		for _, op := range order {
			if err := d.ApplyRemoteInsert(op); err != nil {
				t.Fatal(err)
			}
		}
		return d.String()
	}

	order1 := allOps                                                          // A, B, C
	order2 := append(append(append([]InsertOp{}, opsC...), opsA...), opsB...) // C, A, B
	order3 := append(append(append([]InsertOp{}, opsB...), opsC...), opsA...) // B, C, A

	r1 := applyInOrder(order1)
	r2 := applyInOrder(order2)
	r3 := applyInOrder(order3)

	t.Logf("order A,B,C -> %q", r1)
	t.Logf("order C,A,B -> %q", r2)
	t.Logf("order B,C,A -> %q", r3)

	if r1 != r2 || r2 != r3 {
		t.Fatalf("convergence failed depending on delivery order:\n  A,B,C -> %q\n  C,A,B -> %q\n  B,C,A -> %q", r1, r2, r3)
	}
}

func contains(s, sub string) bool {
	return len(s) >= len(sub) && (func() bool {
		for i := 0; i+len(sub) <= len(s); i++ {
			if s[i:i+len(sub)] == sub {
				return true
			}
		}
		return false
	})()
}
