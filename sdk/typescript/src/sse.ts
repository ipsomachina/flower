/** Default bytes in one SSE event, including field names and comments. */
export const defaultMaxWatchEventBytes = 16 * 1024 * 1024;

export class InvalidEventStream extends Error {}

interface EventFrame {
  type: string;
  data: string;
}

// SSE field names and delimiters are ASCII. Values remain UTF-8 bytes.
function valueStart(block: Uint8Array, start: number, end: number, field: string) {
  const colon = start + field.length;
  if (colon > end || (colon < end && block[colon] !== 58)) return -1;
  for (let i = 0; i < field.length; i++) {
    if (block[start + i] !== field.charCodeAt(i)) return -1;
  }
  if (colon === end) return end;
  return block[colon + 1] === 32 ? colon + 2 : colon + 1;
}

// Buffer bytes, not a string or an array entry per transport chunk. Both a
// multiline event and an HTTP refusal can be split into one-byte reads.
class ByteBuffer {
  private storage: Uint8Array;
  length = 0;

  constructor(private readonly limit: number) {
    this.storage = new Uint8Array(Math.min(1024, limit));
  }

  append(bytes: Uint8Array, newline = false) {
    const end = this.length + bytes.length;
    const needed = end + Number(newline);
    if (needed > this.limit) throw new InvalidEventStream(`Watch data exceeds ${this.limit} bytes`);
    if (needed > this.storage.length) {
      const larger = new Uint8Array(
        Math.min(this.limit, Math.max(needed, this.storage.length * 2)),
      );
      larger.set(this.storage.subarray(0, this.length));
      this.storage = larger;
    }
    this.storage.set(bytes, this.length);
    if (newline) this.storage[end] = 10;
    this.length = needed;
  }

  /** The returned view is valid until the next append. */
  take(): Uint8Array {
    const block = this.storage.subarray(0, this.length);
    // A small snapshot or heartbeat after a burst should not keep its peak
    // allocation alive for the lifetime of the subscription.
    if (this.storage.length > Math.max(64 * 1024, 4 * this.length)) {
      this.storage = new Uint8Array(Math.max(1024, this.length));
    }
    this.length = 0;
    return block;
  }
}

/** Buffer just the current block. Recognize CR, LF and CRLF before decoding so
 * split UTF-8 characters and a CRLF spanning two reads both survive intact. */
class EventParser {
  private readonly buffer: ByteBuffer;
  private lineStart = 0;
  private afterCR = false;
  private firstBlock = true;
  private readonly decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

  constructor(
    limit: number,
    private readonly onHeartbeat?: () => void,
  ) {
    this.buffer = new ByteBuffer(limit);
  }

  private dispatch(): EventFrame | undefined {
    const block = this.buffer.take();
    const bom = this.firstBlock && block[0] === 0xef && block[1] === 0xbb && block[2] === 0xbf;
    this.firstBlock = false;
    this.lineStart = 0;
    let type = "message";
    let written = 0;
    let hasData = false;
    // Compact the data fields into the processed prefix of the same block.
    // Even millions of short lines need no array of per-line strings.
    try {
      for (let start = bom ? 3 : 0; start < block.length; ) {
        const end = block.indexOf(10, start); // push() terminates each stored line with LF.
        const data = valueStart(block, start, end, "data");
        if (data >= 0) {
          if (hasData) block[written++] = 10;
          block.copyWithin(written, data, end);
          written += end - data;
          hasData = true;
        } else {
          const event = valueStart(block, start, end, "event");
          if (event >= 0) type = this.decoder.decode(block.subarray(event, end));
        }
        start = end + 1;
      }
      if (hasData) return { type, data: this.decoder.decode(block.subarray(0, written)) };
    } catch {
      throw new InvalidEventStream("Watch event contains invalid UTF-8");
    }
    this.onHeartbeat?.();
  }

  *push(chunk: Uint8Array): Generator<EventFrame> {
    let start = 0;
    for (let i = 0; i < chunk.length; i++) {
      const byte = chunk[i];
      if (this.afterCR) {
        this.afterCR = false;
        if (byte === 10) {
          start = i + 1;
          continue;
        }
      }
      if (byte !== 10 && byte !== 13) continue;
      const part = chunk.subarray(start, i);
      this.afterCR = byte === 13;
      start = i + 1;
      if (part.length === 0 && this.buffer.length === this.lineStart) {
        const frame = this.dispatch();
        if (frame) yield frame;
      } else {
        this.buffer.append(part, true);
        this.lineStart = this.buffer.length;
      }
    }
    this.buffer.append(chunk.subarray(start));
  }
}

async function* readChunks(body: ReadableStream<Uint8Array>, signal: AbortSignal) {
  const reader = body.getReader();
  const cancel = () => {
    void reader.cancel().catch(() => {});
  };
  signal.addEventListener("abort", cancel, { once: true });
  try {
    while (!signal.aborted) {
      // Flower sends a heartbeat every 15 seconds. A half-open TCP connection
      // may never produce EOF; use the same three-heartbeat bound as Rust.
      let stalled = false;
      const timer = setTimeout(() => {
        stalled = true;
        cancel();
      }, 45_000);
      let chunk: ReadableStreamReadResult<Uint8Array>;
      try {
        do {
          chunk = await reader.read();
        } while (!chunk.done && !signal.aborted && chunk.value.length === 0);
      } finally {
        clearTimeout(timer);
      }
      if (stalled) throw new Error("No watch data or heartbeat for 45 seconds");
      if (chunk.done || signal.aborted) return;
      yield chunk.value;
    }
  } finally {
    signal.removeEventListener("abort", cancel);
    cancel();
    reader.releaseLock();
  }
}

export async function* readEvents(
  body: ReadableStream<Uint8Array>,
  signal: AbortSignal,
  limit = defaultMaxWatchEventBytes,
  onHeartbeat?: () => void,
) {
  const parser = new EventParser(limit, onHeartbeat);
  for await (const chunk of readChunks(body, signal)) {
    if (signal.aborted) return;
    for (const frame of parser.push(chunk)) {
      yield frame;
      if (signal.aborted) return;
    }
  }
}

export async function readErrorText(
  body: ReadableStream<Uint8Array> | null,
  signal: AbortSignal,
  limit: number,
) {
  if (!body) return "";
  const buffer = new ByteBuffer(limit);
  for await (const chunk of readChunks(body, signal)) buffer.append(chunk);
  try {
    return new TextDecoder("utf-8", { fatal: true }).decode(buffer.take());
  } catch {
    throw new InvalidEventStream("Watch error contains invalid UTF-8");
  }
}
