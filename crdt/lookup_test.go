package crdt

import "testing"

func TestLookup(t *testing.T) {
	d := NewDocument("a")
	ops := typeFrom(t, d, StartOfDocument(), "abc")
	mid, _ := d.LocalInsert(ops[0].ID, 'X') // splits the run after 'a'
	d.LocalDelete(ops[1].ID)                // 'b'

	cases := []struct {
		name    string
		id      ID
		value   rune
		left    ID
		deleted bool
	}{
		{"first char of a run", ops[0].ID, 'a', StartOfDocument(), false},
		{"char inside a run, origin is the previous char", ops[2].ID, 'c', ops[1].ID, false},
		{"deleted char", ops[1].ID, 'b', ops[0].ID, true},
		{"char created by a split", mid.ID, 'X', ops[0].ID, false},
	}
	for _, c := range cases {
		op, deleted, ok := d.Lookup(c.id)
		if !ok || op.ID != c.id || op.Value != c.value || op.LeftOrigin != c.left || deleted != c.deleted {
			t.Errorf("%s: got %+v deleted=%v ok=%v", c.name, op, deleted, ok)
		}
	}
	if _, _, ok := d.Lookup(StartOfDocument()); ok {
		t.Error("the root is not a character")
	}
	if _, _, ok := d.Lookup(ID{Counter: 99, SiteID: "nobody"}); ok {
		t.Error("an unknown id must not be found")
	}
}
