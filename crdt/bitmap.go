package crdt

import "math/bits"

// bitmap is a dense array of bits, one per character of a run. Characters of
// a run are numbered 0..length-1, a small contiguous range, so a bitmap is both
// simpler and much cheaper than a map[int]bool.
//
// It grows lazily: bits beyond the stored words read as 0 ("not deleted"),
// which is exactly right for characters appended after the last deletion.
type bitmap []uint64

func (b bitmap) get(i int) bool {
	w := i >> 6
	return w < len(b) && b[w]&(1<<(uint(i)&63)) != 0
}

// set sets bit i and reports whether it changed (false if it was already set).
func (b *bitmap) set(i int) bool {
	w := i >> 6
	for len(*b) <= w {
		*b = append(*b, 0)
	}
	mask := uint64(1) << (uint(i) & 63)
	if (*b)[w]&mask != 0 {
		return false
	}
	(*b)[w] |= mask
	return true
}

// count returns the number of set bits.
func (b bitmap) count() int {
	n := 0
	for _, w := range b {
		n += bits.OnesCount64(w)
	}
	return n
}

// slice returns a NEW bitmap holding bits [from, to) of b, renumbered from 0.
// Used when a run is split in two.
//
// Only the words that can contain set bits are allocated: a run with no (or
// few) deletions splits without allocating a full-size bitmap.
func (b bitmap) slice(from, to int) bitmap {
	n := to - from
	if n <= 0 {
		return nil
	}
	base := from >> 6
	words := (n + 63) >> 6
	if avail := len(b) - base; avail < words {
		words = avail // bits past the end of b are all zero: no storage needed
	}
	if words <= 0 {
		return nil
	}

	out := make(bitmap, words)
	shift := uint(from) & 63
	for w := range out {
		v := b[base+w] >> shift
		if shift != 0 && base+w+1 < len(b) {
			v |= b[base+w+1] << (64 - shift)
		}
		out[w] = v
	}
	if tail := uint(n) & 63; tail != 0 && words == (n+63)>>6 { // clear bits past the end
		out[len(out)-1] &= (1 << tail) - 1
	}
	// drop trailing zero words: absent words read as 0 anyway
	for len(out) > 0 && out[len(out)-1] == 0 {
		out = out[:len(out)-1]
	}
	return out
}

// truncate keeps only bits [0, n), clearing everything at or beyond n.
func (b *bitmap) truncate(n int) {
	words := (n + 63) >> 6
	if words < len(*b) {
		*b = (*b)[:words]
	}
	if tail := uint(n) & 63; tail != 0 && len(*b) == words && words > 0 {
		(*b)[words-1] &= (1 << tail) - 1
	}
	for len(*b) > 0 && (*b)[len(*b)-1] == 0 {
		*b = (*b)[:len(*b)-1]
	}
}
