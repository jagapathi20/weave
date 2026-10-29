// Generates one random concurrent editing session with the JavaScript editor
// and prints it as JSON, for the Go side to replay and compare:
//   node js/session.mjs <seed>
//
// Three users type, delete, undo and redo; operations are delivered in random
// (but causally valid) order. The output lists every operation in the order it
// was GENERATED (so every operation's dependencies come earlier), and the final
// element sequence of the first replica.
import { Editor, ROOT } from "./editor.mjs";

const seed = Number(process.argv[2] ?? 1);
function mulberry32(a) {
  return () => {
    a |= 0; a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
const rnd = mulberry32(seed);
const int = (n) => Math.floor(rnd() * n);

const sites = ["A", "B", "C"];
const eds = sites.map((s) => new Editor(s));
const pending = sites.map(() => []);
const log = [];
const letters = Array.from("abcdefghij éü世");

const same = (a, b) => a.c === b.c && a.s === b.s;
const dep = (op) => (op.insert ? op.insert.left : op.delete.id);
const ready = (e, op) => same(dep(op), ROOT) || e.doc.lookup(dep(op)) !== null;

function broadcast(from, ops) {
  for (const op of ops) {
    log.push(op);
    pending.forEach((q, j) => { if (j !== from) q.push(op); });
  }
}
function deliverOne(j) {
  const idx = [];
  pending[j].forEach((op, k) => { if (ready(eds[j], op)) idx.push(k); });
  if (idx.length === 0) return false;
  const k = idx[int(idx.length)];
  const [op] = pending[j].splice(k, 1);
  eds[j].applyRemote(op);
  return true;
}

for (let step = 0; step < 150; step++) {
  const i = int(3);
  while (int(3) === 0 && deliverOne(i)) { /* catch up first, sometimes */ }
  const e = eds[i];
  const len = Array.from(e.text()).length;
  const r = int(100);
  if (r < 40) broadcast(i, [e.insert(int(len + 1), letters[int(letters.length)])]);
  else if (r < 55) { if (len > 0) broadcast(i, [e.delete(int(len))]); }
  else if (r < 68) { e.beginGroup(); for (let k = 0, n = 1 + int(3); k < n; k++) broadcast(i, [e.insert(Array.from(e.text()).length, letters[int(letters.length)])]); e.endGroup(); }
  else if (r < 82) broadcast(i, e.undo());
  else if (r < 93) broadcast(i, e.redo());
  else deliverOne(i);
}
for (let again = true; again;) { // drain
  again = false;
  for (let j = 0; j < 3; j++) while (deliverOne(j)) again = true;
}

const texts = eds.map((e) => e.text());
if (!texts.every((t) => t === texts[0])) {
  console.error("JavaScript replicas diverged:", texts);
  process.exit(2);
}
console.log(JSON.stringify({
  seed,
  ops: log,
  text: texts[0],
  elements: eds[0].doc.elems.map((e) => ({ id: e.id, value: e.value, left: e.left, deleted: e.deleted })),
}));
