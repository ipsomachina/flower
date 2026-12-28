// Build both SDKs, then run node bench/protocol.mjs /path/to/other/dist/protocol.js
// Set CHROME_BIN to repeat the same samples in a local browser.
import { readFile } from "node:fs/promises";
import { chromium } from "playwright-core";

const files = [process.argv[2], new URL("../dist/protocol.js", import.meta.url)];
const urls = await Promise.all(
  files.map(
    async (file) => `data:text/javascript;base64,${(await readFile(file)).toString("base64")}`,
  ),
);

async function compare(urls) {
  const decoders = await Promise.all(urls.map((url) => import(url)));
  const rows = Array.from({ length: 10_000 }, (_, id) => ({
    id,
    label: `Café ${id}`,
    note: id % 2 ? "block 1" : "driver 🧑‍🚀",
    count: 3,
    done: false,
  }));
  const cases = [
    ["ack", null, 3000],
    ["one row", rows[1], 1500],
    ["256 rows", rows.slice(0, 256), 15],
    ["10k rows", rows, 1],
    ["10k numbers", rows.map((r) => r.id), 4],
    ["300k string", "z".repeat(300000), 10],
  ];
  const results = [];
  for (const [name, value, count] of cases) {
    const text = `{"ok":true,"revision":9007199254740993,"position":30,"value":${JSON.stringify(value)}}`;
    const samples = [[], []];
    for (let round = 0; round < 16; round++) {
      for (const i of round % 2 ? [1, 0] : [0, 1]) {
        const { parseWireObject, counter } = decoders[i];
        let last;
        const start = performance.now();
        for (let n = 0; n < count; n++) last = parseWireObject(text);
        const us = ((performance.now() - start) * 1000) / count;
        if (
          counter(last, "revision") !== 9007199254740993n ||
          JSON.stringify(last.value) !== JSON.stringify(value)
        )
          throw new Error(name);
        if (round >= 4) samples[i].push(us);
      }
    }
    const [base, candidate] = samples.map((times) => {
      times.sort((a, b) => a - b);
      return Number(((times[5] + times[6]) / 2).toFixed(2));
    });
    results.push({ name, base, candidate });
  }
  return results;
}

console.log("Median microseconds per decode", process.version);
console.table(await compare(urls));
if (process.env.CHROME_BIN) {
  const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
  try {
    console.log("Median microseconds per decode", browser.version());
    console.table(await (await browser.newPage()).evaluate(compare, urls));
  } finally {
    await browser.close();
  }
}
