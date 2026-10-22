package crdt

import (
	"fmt"
	"testing"
)

// Typing at the end of the document: every insert is anchored to the
// previous character. With the old indexOf this is an O(n) scan per insert.
func BenchmarkAppendNew(b *testing.B) {
	for _, n := range []int{1000, 10000, 50000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			for it := 0; it < b.N; it++ {
				d := NewDocument("a")
				anchor := StartOfDocument()
				for k := 0; k < n; k++ {
					op, _ := d.LocalInsert(anchor, 'x')
					anchor = op.ID
				}
			}
		})
	}
}

func BenchmarkAppendReference(b *testing.B) {
	for _, n := range []int{1000, 10000, 50000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			for it := 0; it < b.N; it++ {
				d := newRefDocument("a")
				anchor := StartOfDocument()
				for k := 0; k < n; k++ {
					op, _ := d.LocalInsert(anchor, 'x')
					anchor = op.ID
				}
			}
		})
	}
}
