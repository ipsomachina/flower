import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { readFile } from "node:fs/promises";
import test from "node:test";
import { watchWire } from "../integration/live-delta-wire.mjs";

test("the benchmark proxy counts complete server frames across split SSE delimiters", async () => {
  const { frames } = JSON.parse(
    await readFile(
      new URL("../../../crates/flower-protocol/fixtures/live-watch.json", import.meta.url),
      "utf8",
    ),
  );
  const body = Buffer.from(`: watching\n\n${frames.join(": watching\n\n")}`);
  const expected = frames.map((text) => ({
    kind: text.slice(7, text.indexOf("\n")),
    bytes: Buffer.byteLength(text),
    text,
  }));
  for (const width of [1, 2, 7, 64, Buffer.byteLength(frames[0]) - 1, body.length]) {
    const wire = watchWire(true);
    const response = new EventEmitter();
    wire.observe("/v1/watch", response, true);
    for (let i = 0; i < body.length; i += width) response.emit("data", body.subarray(i, i + width));
    assert.deepEqual(wire.streams[0].frames, expected);
  }
});
