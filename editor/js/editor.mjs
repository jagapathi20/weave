// A JavaScript port of the Go `editor` package (selective undo/redo), together
// with a minimal replica of the document CRDT it runs on.
//
// The replica is a plain character-level RGA (one element per character, an
// array in document order). It is written for clarity, not speed; it follows
// exactly the rules of the Go server's CRDT:
//   - every character has an id {c: counter, s: site} and a left origin;
//   - a new character goes right after its left origin, skipping over every
//     following element whose id is GREATER than the new id;
//   - ids compare by counter, then by site;
//   - deleting only sets a tombstone flag; elements are never removed.
//
// If your client already has its own replica, keep it and port only `Editor`:
// it needs insert-after, delete, lookup(id), idAt(visibleIndex), text().

export const ROOT = { c: 0, s: "" };
const key = (id) => `${id.c}:${id.s}`;
const same = (a, b) => a.c === b.c && a.s === b.s;
const less = (a, b) => a.c < b.c || (a.c === b.c && a.s < b.s);

export class Doc {
  constructor(site) {
    this.site = site;
    this.counter = 0;
    this.elems = []; // {id, value, left, deleted} in document order
    this.index = new Map();
  }

  _insertAfter(leftId, id, value) {
    let i = 0;
    if (!same(leftId, ROOT)) {
      if (!this.index.has(key(leftId))) throw new Error(`left origin ${key(leftId)} not found`);
      i = this.elems.findIndex((e) => same(e.id, leftId)) + 1;
    }
    while (i < this.elems.length && less(id, this.elems[i].id)) i++; // skip greater ids
    const el = { id, value, left: leftId, deleted: false };
    this.elems.splice(i, 0, el);
    this.index.set(key(id), el);
  }

  localInsert(leftId, value) {
    this.counter++;
    const id = { c: this.counter, s: this.site };
    this._insertAfter(leftId, id, value);
    return { id, value, left: leftId };
  }

  applyRemoteInsert(op) {
    if (this.index.has(key(op.id))) return; // idempotent
    if (op.id.c > this.counter) this.counter = op.id.c;
    this._insertAfter(op.left, op.id, op.value);
  }

  localDelete(id) {
    const el = this.index.get(key(id));
    if (!el) throw new Error(`unknown id ${key(id)}`);
    el.deleted = true;
    return { id };
  }

  applyRemoteDelete(op) {
    const el = this.index.get(key(op.id));
    if (!el) throw new Error(`unknown id ${key(op.id)}`);
    el.deleted = true;
  }

  // lookup returns {op: {id, value, left}, deleted} or null.
  lookup(id) {
    const el = this.index.get(key(id));
    return el ? { op: { id: el.id, value: el.value, left: el.left }, deleted: el.deleted } : null;
  }

  idAt(visibleIndex) {
    if (visibleIndex < 0) return ROOT;
    let n = -1;
    for (const el of this.elems) {
      if (el.deleted) continue;
      if (++n === visibleIndex) return el.id;
    }
    throw new Error(`visible index ${visibleIndex} out of range`);
  }

  text() {
    return this.elems.filter((e) => !e.deleted).map((e) => e.value).join("");
  }
}

const INSERT = 0;
const DELETE = 1;

export class Editor {
  constructor(site, { maxHistory = 1000 } = {}) {
    this.doc = new Doc(site);
    this.undoStack = []; // top = last: most recent
    this.redoStack = []; // top = last: the OLDEST entry of the most recently undone group
    this.known = new Map(); // current element id -> character record
    this.maxHistory = maxHistory;
    this.nextGroup = 0;
    this.curGroup = 0;
    this.inGroup = false;
  }

  text() { return this.doc.text(); }

  // remote operations: {insert:{id,value,left}} or {delete:{id}}
  applyRemote(op) {
    if (op.insert) this.doc.applyRemoteInsert(op.insert);
    else if (op.delete) this.doc.applyRemoteDelete(op.delete);
    else throw new Error("empty operation");
  }

  beginGroup() { this.inGroup = true; this.curGroup = ++this.nextGroup; }
  endGroup() { this.inGroup = false; }
  _groupForNewEdit() { return this.inGroup ? this.curGroup : ++this.nextGroup; }

  // Returns the operation to send: {insert:{...}}
  insert(index, ch) {
    const anchor = this.doc.idAt(index - 1);
    const op = this.doc.localInsert(anchor, ch);
    const c = { id: op.id, value: ch, uses: 0 };
    this._pushFresh({ kind: INSERT, ch: c, group: this._groupForNewEdit() });
    return { insert: op };
  }

  // Returns the operation to send: {delete:{id}}
  delete(index) {
    const id = this.doc.idAt(index);
    const info = this.doc.lookup(id);
    const op = this.doc.localDelete(id);
    let c = this.known.get(key(id));
    if (!c) c = { id, value: info.op.value, uses: 0 };
    this._pushFresh({ kind: DELETE, ch: c, group: this._groupForNewEdit() });
    return { delete: op };
  }

  _retain(c) { c.uses++; this.known.set(key(c.id), c); }
  _release(c) {
    c.uses--;
    if (c.uses <= 0 && this.known.get(key(c.id)) === c) this.known.delete(key(c.id));
  }

  _pushFresh(en) {
    // retain BEFORE releasing the discarded redo entries (they may share the character)
    this._retain(en.ch);
    for (const old of this.redoStack) this._release(old.ch);
    this.redoStack = [];
    this.undoStack.push(en);
    while (this.undoStack.length > this.maxHistory && this.undoStack.length > 0) {
      const g = this.undoStack[0].group;
      let n = 0;
      while (n < this.undoStack.length && this.undoStack[n].group === g) this._release(this.undoStack[n++].ch);
      this.undoStack = this.undoStack.slice(n);
    }
  }

  canUndo() { return this.undoStack.length > 0; }
  canRedo() { return this.redoStack.length > 0; }

  _popGroup(stack) {
    const g = stack[stack.length - 1].group;
    let start = stack.length;
    while (start > 0 && stack[start - 1].group === g) start--;
    return stack.splice(start); // removes and returns the group, in stack order
  }

  // Returns the operations to send (empty when there is nothing to undo).
  undo() {
    while (this.undoStack.length > 0) {
      const grp = this._popGroup(this.undoStack);
      const ops = [];
      for (let i = grp.length - 1; i >= 0; i--) { // newest first
        const op = this._apply(grp[i], true);
        if (!op) { this._release(grp[i].ch); continue; }
        ops.push(op);
        this.redoStack.push(grp[i]); // newest first, so the OLDEST ends on top
      }
      if (ops.length > 0) return ops;
    }
    return [];
  }

  redo() {
    while (this.redoStack.length > 0) {
      const grp = this._popGroup(this.redoStack);
      const ops = [];
      for (let i = grp.length - 1; i >= 0; i--) { // top of the stack = oldest first
        const op = this._apply(grp[i], false);
        if (!op) { this._release(grp[i].ch); continue; }
        ops.push(op);
        this.undoStack.push(grp[i]);
      }
      if (ops.length > 0) return ops;
    }
    return [];
  }

  // undo-insert and redo-delete both DELETE; undo-delete and redo-insert both RE-INSERT.
  _apply(en, reverse) {
    const wantDeleted = (en.kind === INSERT) === reverse;
    const info = this.doc.lookup(en.ch.id);
    if (!info) throw new Error(`history refers to unknown character ${key(en.ch.id)}`);
    if (info.deleted === wantDeleted) return null; // already in the wanted state: nothing to do

    if (wantDeleted) return { delete: this.doc.localDelete(en.ch.id) };

    // Re-insert as a NEW element right after the TOMBSTONE of the one it replaces,
    // then repoint the shared record so every history entry follows the new element.
    const ins = this.doc.localInsert(en.ch.id, en.ch.value);
    if (this.known.get(key(en.ch.id)) === en.ch) this.known.delete(key(en.ch.id));
    en.ch.id = ins.id;
    this.known.set(key(ins.id), en.ch);
    return { insert: ins };
  }
}
