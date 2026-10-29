// Replays editor/testdata/vectors.json against the JavaScript editor.
//   node js/run_vectors.mjs
import { readFileSync } from "node:fs";
import { Editor } from "./editor.mjs";

const file = JSON.parse(readFileSync(new URL("../testdata/vectors.json", import.meta.url)));
let steps = 0;
for (const sc of file.scenarios) {
  const e = new Editor("a");
  sc.steps.forEach((st, i) => {
    switch (st.do) {
      case "insert": e.insert(st.index ?? 0, st.char); break;
      case "delete": e.delete(st.index ?? 0); break;
      case "undo": e.undo(); break;
      case "redo": e.redo(); break;
      case "beginGroup": e.beginGroup(); break;
      case "endGroup": e.endGroup(); break;
      default: throw new Error(`unknown step ${st.do}`);
    }
    if (e.text() !== st.text) {
      console.error(`FAIL ${sc.name}, step ${i} (${st.do}): got ${JSON.stringify(e.text())}, want ${JSON.stringify(st.text)}`);
      process.exit(1);
    }
    steps++;
  });
}
console.log(`ok: ${file.scenarios.length} scenarios, ${steps} steps`);