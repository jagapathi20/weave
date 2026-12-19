package crdt

import (
	"fmt"
	"math/rand"
	"runtime"
	"testing"
)

// buildTyped creates a document by typing n characters in order (the common case).
func buildTyped(n int) *Document {
	d := NewDocument("a")
	anchor := StartOfDocument()
	for i := 0; i < n; i++ {
		op, _ := d.LocalInsert(anchor, rune('a'+i%26))
		anchor = op.ID
	}
	return d
}

func buildTypedList(n int) *charDocument {
	d := newCharDocument("a")
	anchor := StartOfDocument()
	for i := 0; i < n; i++ {
		op, _ := d.LocalInsert(anchor, rune('a'+i%26))
		anchor = op.ID
	}
	return d
}

func BenchmarkTypeAtEnd_Runs(b *testing.B) {
	for _, n := range []int{10_000, 100_000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			for it := 0; it < b.N; it++ {
				buildTyped(n)
			}
		})
	}
}

func BenchmarkTypeAtEnd_CharList(b *testing.B) {
	for _, n := range []int{10_000, 100_000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			for it := 0; it < b.N; it++ {
				buildTypedList(n)
			}
		})
	}
}

// 1,000 inserts at random places inside a 100,000-character document.
func BenchmarkRandomEdits_Runs(b *testing.B) {
	for it := 0; it < b.N; it++ {
		b.StopTimer()
		d := buildTyped(100_000)
		ops, _ := d.Snapshot()
		rng := rand.New(rand.NewSource(1))
		b.StartTimer()
		for k := 0; k < 1000; k++ {
			d.LocalInsert(ops[rng.Intn(len(ops))].ID, 'X')
		}
	}
}

func BenchmarkRandomEdits_CharList(b *testing.B) {
	for it := 0; it < b.N; it++ {
		b.StopTimer()
		d := buildTypedList(100_000)
		ops, _ := d.Snapshot()
		rng := rand.New(rand.NewSource(1))
		b.StartTimer()
		for k := 0; k < 1000; k++ {
			d.LocalInsert(ops[rng.Intn(len(ops))].ID, 'X')
		}
	}
}

func BenchmarkIDAt_Runs(b *testing.B) {
	d := buildTyped(100_000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.IDAt(90_000)
	}
}

func BenchmarkIDAt_CharList(b *testing.B) {
	d := buildTypedList(100_000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.IDAt(90_000)
	}
}

func BenchmarkString_Runs(b *testing.B) {
	d := buildTyped(100_000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = d.String()
	}
}

func BenchmarkString_CharList(b *testing.B) {
	d := buildTypedList(100_000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = d.String()
	}
}

func heapInUse() uint64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

// Not a pass/fail test of speed: prints how much memory each representation
// needs for the same 100,000-character document.
func TestReportMemory(t *testing.T) {
	const n = 100_000

	base := heapInUse()
	runsDoc := buildTyped(n)
	// A realistic sprinkling of editing: 2% mid-document inserts, 5% deletes.
	// The typed characters have the known ids {1..n, "a"}, so no snapshot has to
	// be kept alive (which would itself be counted as heap).
	rng := rand.New(rand.NewSource(7))
	pick := func() ID { return ID{Counter: uint64(1 + rng.Intn(n)), SiteID: "a"} }
	for k := 0; k < n/50; k++ {
		runsDoc.LocalInsert(pick(), 'X')
	}
	for k := 0; k < n/20; k++ {
		runsDoc.LocalDelete(pick())
	}
	runsHeap := heapInUse() - base
	st := runsDoc.Stats()

	runtime.KeepAlive(runsDoc)
	runsDoc = nil
	base = heapInUse()
	listDoc := buildTypedList(n)
	rng = rand.New(rand.NewSource(7))
	for k := 0; k < n/50; k++ {
		listDoc.LocalInsert(pick(), 'X')
	}
	for k := 0; k < n/20; k++ {
		listDoc.LocalDelete(pick())
	}
	listHeap := heapInUse() - base
	runtime.KeepAlive(listDoc)

	t.Logf("%d characters (+%d inserts, +%d deletes): run-based = %d runs, %.0f KB heap; character-level = %.0f KB heap; ratio %.1fx",
		n, n/50, n/20, st.Runs, float64(runsHeap)/1024, float64(listHeap)/1024, float64(listHeap)/float64(runsHeap))
}

// The WORST case for runs: every character is inserted at the very start of the
// document, so nothing ever coalesces and there is one run per character.
func TestReportWorstCaseMemory(t *testing.T) {
	const n = 50_000

	base := heapInUse()
	d := NewDocument("a")
	for i := 0; i < n; i++ {
		d.LocalInsert(StartOfDocument(), 'x')
	}
	runsHeap := heapInUse() - base
	st := d.Stats()
	runtime.KeepAlive(d)
	d = nil

	base = heapInUse()
	l := newCharDocument("a")
	for i := 0; i < n; i++ {
		l.LocalInsert(StartOfDocument(), 'x')
	}
	listHeap := heapInUse() - base
	runtime.KeepAlive(l)

	t.Logf("WORST CASE, %d characters each inserted at the document start: %d runs, run-based %.0f KB vs character-level %.0f KB (%.2fx)",
		n, st.Runs, float64(runsHeap)/1024, float64(listHeap)/1024, float64(runsHeap)/float64(listHeap))
}
