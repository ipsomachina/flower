import { execFileSync } from "node:child_process";

// Nearest-rank percentiles. All pagination trials report milliseconds to
// three decimal places and fail explicitly when no samples were collected.
export function percentiles(samples) {
  if (!samples.length || !samples.every(Number.isFinite)) {
    throw new RangeError("Expected finite benchmark samples");
  }
  const sorted = samples.toSorted((a, b) => a - b);
  return Object.fromEntries(
    [50, 95, 99].map((p) => [
      `p${p}`,
      Number(sorted[Math.ceil((sorted.length * p) / 100) - 1].toFixed(3)),
    ]),
  );
}

export function processStats(pid) {
  const [rss, cpu] = execFileSync("ps", ["-p", String(pid), "-o", "rss=,time="], {
    encoding: "utf8",
  })
    .trim()
    .split(/\s+/);
  const [clock, days = "0"] = cpu.split("-").reverse();
  const seconds = clock.split(":").reduce((n, part) => n * 60 + Number(part), 0);
  return { rssKiB: Number(rss), cpuMs: (Number(days) * 86400 + seconds) * 1000 };
}
