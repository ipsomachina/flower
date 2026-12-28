import assert from "node:assert/strict";
import test from "node:test";
import { select } from "../dist/projection-read.js";

test("bounded pages across blocks match a stable sort of the filtered rows", () => {
  const rows = Array.from({ length: 480 }, (_, i) => [
    String(i).padStart(3, "0"),
    { rank: (i * 17) % 13, label: i % 4 ? "Zürich" : "Basel", ...(i % 3 && { note: null }) },
  ]);
  const blocks = [];
  for (let i = 0; i < rows.length; i += 48)
    blocks.push(new Map(rows.slice(i, i + 48).map((pair) => [pair[0], pair])));
  for (const ordered of [true, false]) {
    const source = ordered ? blocks : [...blocks].reverse();
    const read = (query) => select(source, rows.length, query, ordered);
    assert.deepEqual(read({ offset: 96, limit: 50 }), rows.slice(96, 146));
    assert.deepEqual(read({ orderBy: "missing", offset: 3, limit: 4 }), rows.slice(3, 7));
    const query = { where: { note: null }, search: { field: "label", text: "ZÜR" } };
    const filtered = rows.filter(([, r]) => r.note === null && r.label === "Zürich");
    assert.deepEqual(read({ ...query, offset: 48, limit: 5 }), filtered.slice(48, 53));
    const ranked = filtered.sort(([, a], [, b]) => b.rank - a.rank);
    const sorted = { ...query, orderBy: "rank", direction: "desc" };
    assert.deepEqual(read({ ...sorted, offset: 3, limit: 4 }), ranked.slice(3, 7));
    assert.deepEqual(read(sorted), ranked);
  }
});
