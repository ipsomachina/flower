// Observe the release server's uncompressed, LF-delimited SSE body. Scan each
// transport chunk once. Joining a split frame once keeps large snapshots from
// repeatedly copying a growing prefix on the proxy's delivery path.
export function watchWire(retain = false) {
  const streams = [];
  function observe(path, response, deltas) {
    const frames = [];
    streams.push({ path, frames, deltas });
    let parts = [];
    let bytes = 0;
    function append(part) {
      parts.push(part);
      bytes += part.length;
    }
    function finish() {
      const block = parts.length === 1 ? parts[0] : Buffer.concat(parts, bytes);
      if (block.subarray(0, 6).toString() === "event:") {
        frames.push({
          kind: block.toString("utf8", 6, block.indexOf(10)).trim(),
          bytes,
          ...(retain && { text: block.toString("utf8") }),
        });
      }
      parts = [];
      bytes = 0;
    }
    response.on("data", (chunk) => {
      if (!chunk.length) return;
      let start = 0;
      if (parts.at(-1)?.at(-1) === 10 && chunk[0] === 10) {
        append(chunk.subarray(0, 1));
        finish();
        start = 1;
      }
      for (let end = chunk.indexOf("\n\n", start); end !== -1; end = chunk.indexOf("\n\n", start)) {
        append(chunk.subarray(start, end + 2));
        finish();
        start = end + 2;
      }
      if (start < chunk.length) append(chunk.subarray(start));
    });
  }
  return { streams, observe };
}
