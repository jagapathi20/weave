// Package editor is the CLIENT-side half of a collaborative text editor: a
// local replica of the document plus selective undo and redo.
//
// Undo here is SELECTIVE (local): it reverses only this user's own operations,
// whatever other people did in between. It is entirely client-side. Every
// undo or redo is turned into ordinary insert and delete operations that are
// sent to the server exactly like typing, so the server needs no new logic.
//
//	undo an insert -> send a DELETE of the character that was inserted
//	undo a delete  -> send a FRESH INSERT that recreates the character,
//	                  anchored right after the deleted element itself
//
// Why a fresh insert and not "un-delete": a deletion is a tombstone flag. If
// two operations could switch that flag either way (delete, un-delete), the
// final state would depend on the order the server happened to receive them,
// which is not deterministic. Inserts are ordered by the CRDT's tie-break rule
// and deletes only ever set the flag, so nothing here can depend on arrival
// order.
//
// Where the recreated character goes: immediately after the TOMBSTONE of the
// character it replaces. A tombstone never moves, so this puts the character
// exactly where it used to be, whatever was typed around it in the meantime.
// (Anchoring at the character's ORIGINAL left origin, as one might first expect,
// is wrong: text typed after that anchor since then would end up AFTER the
// restored character instead of before it.)
//
// The one subtlety is IDENTITY. A re-inserted character is a NEW element with a
// NEW id. Older history may still refer to the old one ("undo the typing of this
// 'b'", after 'b' was deleted and then restored). So history entries do not hold
// raw ids; they hold a pointer to a small record of the logical character, whose
// current id is updated on re-insertion. Every entry that mentions that
// character stays correct automatically.
//
// An Editor is NOT safe for concurrent use: like the browser's UI thread, one
// goroutine owns it.
package editor

import (
	"errors"
	"fmt"

	"github.com/jagapathi20/weave/crdt"
)

// Op is one operation to send to the server: exactly one field is set.
type Op struct {
	Insert *crdt.InsertOp
	Delete *crdt.DeleteOp
}

// character is the logical character that history entries refer to.
type character struct {
	id    crdt.ID // the id of the element that CURRENTLY represents it (a tombstone when it is deleted)
	value rune
	uses  int // how many history entries refer to it
}

type kind uint8

const (
	kindInsert kind = iota // this user inserted the character
	kindDelete             // this user deleted the character
)

type entry struct {
	kind  kind
	ch    *character
	group uint64
}

// DefaultMaxHistory is how many undo entries are kept.
const DefaultMaxHistory = 1000

type Editor struct {
	doc *crdt.Document

	undo []entry // top = most recent
	redo []entry // top = the OLDEST entry of the most recently undone group

	known map[crdt.ID]*character // characters referenced by history, by their current id

	maxHistory int
	nextGroup  uint64
	curGroup   uint64
	inGroup    bool
}

type Option func(*Editor)

// WithMaxHistory sets how many undo entries are kept (the oldest groups are dropped).
func WithMaxHistory(n int) Option { return func(e *Editor) { e.maxHistory = n } }

func New(siteID string, opts ...Option) *Editor {
	e := &Editor{
		doc:        crdt.NewDocument(siteID),
		known:      make(map[crdt.ID]*character),
		maxHistory: DefaultMaxHistory,
	}
	for _, o := range opts {
		o(e)
	}
	return e
}

// Doc is the local replica. Apply operations that arrive from the server to
// it (ApplyRemote does so); never edit it directly, or history will not know.
func (e *Editor) Doc() *crdt.Document { return e.doc }

func (e *Editor) Text() string { return e.doc.String() }

// ApplyRemote merges an operation received from the server. History is not
// touched: undo is selective, so other people's edits never enter it.
func (e *Editor) ApplyRemote(op Op) error {
	switch {
	case op.Insert != nil:
		return e.doc.ApplyRemoteInsert(*op.Insert)
	case op.Delete != nil:
		return e.doc.ApplyRemoteDelete(*op.Delete)
	}
	return errors.New("editor: empty operation")
}

// ---- grouping ----------------------------------------------------------------------

// BeginGroup makes every edit until EndGroup ONE undo step (for example, a
// word typed or a selection deleted). Without groups each edit is its own step.
func (e *Editor) BeginGroup() {
	e.inGroup = true
	e.nextGroup++
	e.curGroup = e.nextGroup
}

func (e *Editor) EndGroup() { e.inGroup = false }

func (e *Editor) groupForNewEdit() uint64 {
	if e.inGroup {
		return e.curGroup
	}
	e.nextGroup++
	return e.nextGroup
}

// ---- fresh edits -----------------------------------------------------------------------

// Insert types ch so that it becomes the character at visible position index.
// The returned operation must be sent to the server. A fresh edit clears the
// redo stack (the usual editor convention); the undo stack is kept.
func (e *Editor) Insert(index int, ch rune) (crdt.InsertOp, error) {
	anchor, err := e.doc.IDAt(index - 1) // -1 is the document start
	if err != nil {
		return crdt.InsertOp{}, fmt.Errorf("editor: insert at %d: %w", index, err)
	}
	op, err := e.doc.LocalInsert(anchor, ch)
	if err != nil {
		return crdt.InsertOp{}, err
	}
	c := &character{id: op.ID, value: ch}
	e.known[c.id] = c
	e.pushFresh(entry{kind: kindInsert, ch: c, group: e.groupForNewEdit()})
	return op, nil
}

// Delete removes the character at visible position index. Like Insert it clears
// the redo stack.
func (e *Editor) Delete(index int) (crdt.DeleteOp, error) {
	id, err := e.doc.IDAt(index)
	if err != nil {
		return crdt.DeleteOp{}, fmt.Errorf("editor: delete at %d: %w", index, err)
	}
	info, _, ok := e.doc.Lookup(id)
	if !ok {
		return crdt.DeleteOp{}, fmt.Errorf("editor: no character %v", id)
	}
	op, err := e.doc.LocalDelete(id)
	if err != nil {
		return crdt.DeleteOp{}, err
	}
	// If this user typed (or restored) the character, history already knows it
	// and MUST share the same record; otherwise describe it from the document.
	c := e.known[id]
	if c == nil {
		c = &character{id: id, value: info.Value}
		e.known[id] = c
	}
	e.pushFresh(entry{kind: kindDelete, ch: c, group: e.groupForNewEdit()})
	return op, nil
}

func (e *Editor) pushFresh(en entry) {
	// Retain the new entry's character BEFORE releasing the discarded redo
	// entries: they may refer to the same character, and releasing first could
	// drop its registration while the new entry still needs it.
	e.retain(en.ch)
	for _, old := range e.redo { // a fresh edit invalidates the redo history
		e.release(old.ch)
	}
	e.redo = nil

	e.undo = append(e.undo, en)
	e.enforceLimit()
}

// enforceLimit drops the OLDEST whole groups until the history fits.
func (e *Editor) enforceLimit() {
	for len(e.undo) > e.maxHistory && len(e.undo) > 0 {
		g := e.undo[0].group
		n := 0
		for n < len(e.undo) && e.undo[n].group == g {
			e.release(e.undo[n].ch)
			n++
		}
		e.undo = append([]entry(nil), e.undo[n:]...)
	}
}

func (e *Editor) retain(c *character) {
	c.uses++
	e.known[c.id] = c
}

func (e *Editor) release(c *character) {
	c.uses--
	if c.uses <= 0 && e.known[c.id] == c {
		delete(e.known, c.id)
	}
}

// CanUndo / CanRedo report whether the stacks are non-empty. (An undo can
// still turn out to have nothing to do if everything on the stack was already
// undone by other people's edits; Undo reports that by returning no operations.)
func (e *Editor) CanUndo() bool { return len(e.undo) > 0 }
func (e *Editor) CanRedo() bool { return len(e.redo) > 0 }

// ---- undo / redo ------------------------------------------------------------------------

// Undo reverses this user's most recent step and returns the operations to
// send to the server. It returns no operations when there is nothing to undo.
//
// An entry whose effect is already in place (for example, it inserted a
// character that someone else has since deleted) has nothing to do and is
// skipped, so that one press of undo always changes something visible
// (unless the history is exhausted).
func (e *Editor) Undo() ([]Op, error) {
	for len(e.undo) > 0 {
		grp := e.popGroup(&e.undo)
		var ops []Op
		// Inverse order: newest entry first. grp is oldest-first.
		for i := len(grp) - 1; i >= 0; i-- {
			en := grp[i]
			op, did, err := e.apply(en, true)
			if err != nil {
				return ops, err
			}
			if !did {
				e.release(en.ch)
				continue
			}
			ops = append(ops, op)
			e.redo = append(e.redo, en) // pushed newest-first, so the OLDEST ends on top
		}
		if len(ops) > 0 {
			return ops, nil
		}
	}
	return nil, nil
}

// Redo re-applies the step most recently undone and returns the operations to
// send. It returns no operations when there is nothing to redo.
func (e *Editor) Redo() ([]Op, error) {
	for len(e.redo) > 0 {
		grp := e.popGroup(&e.redo) // the stack top is the OLDEST entry: re-apply from the top down
		var ops []Op
		for i := len(grp) - 1; i >= 0; i-- {
			en := grp[i]
			op, did, err := e.apply(en, false)
			if err != nil {
				return ops, err
			}
			if !did {
				e.release(en.ch)
				continue
			}
			ops = append(ops, op)
			e.undo = append(e.undo, en)
		}
		if len(ops) > 0 {
			return ops, nil
		}
	}
	return nil, nil
}

// popGroup removes and returns the group at the top of a stack, in stack
// order (bottom of the group first).
func (e *Editor) popGroup(stack *[]entry) []entry {
	s := *stack
	g := s[len(s)-1].group
	start := len(s)
	for start > 0 && s[start-1].group == g {
		start--
	}
	grp := append([]entry(nil), s[start:]...)
	*stack = s[:start]
	return grp
}

// apply performs one history entry's effect. reverse=true is undo (the inverse
// of what the entry recorded); reverse=false is redo (what it recorded).
//
//	entry kind   undo                   redo
//	insert       delete the character   re-insert the character
//	delete       re-insert it           delete the character
//
// It does nothing (did=false) if the character is already in the wanted state.
func (e *Editor) apply(en entry, reverse bool) (op Op, did bool, err error) {
	wantDeleted := (en.kind == kindInsert) == reverse // undo-insert and redo-delete both delete
	_, deleted, ok := e.doc.Lookup(en.ch.id)
	if !ok {
		return Op{}, false, fmt.Errorf("editor: history refers to unknown character %v", en.ch.id)
	}
	if deleted == wantDeleted {
		return Op{}, false, nil
	}

	if wantDeleted {
		d, err := e.doc.LocalDelete(en.ch.id)
		if err != nil {
			return Op{}, false, err
		}
		return Op{Delete: &d}, true, nil
	}

	// Re-insert as a NEW element right after the tombstone of the one it
	// replaces, then repoint the shared record so every history entry that
	// mentions this character now follows the new element.
	ins, err := e.doc.LocalInsert(en.ch.id, en.ch.value)
	if err != nil {
		return Op{}, false, err
	}
	if e.known[en.ch.id] == en.ch {
		delete(e.known, en.ch.id)
	}
	en.ch.id = ins.ID
	e.known[ins.ID] = en.ch
	return Op{Insert: &ins}, true, nil
}
