import type { Args, ClientOptions } from "./client.js";
import { normalizeEndpoint } from "./endpoint.js";
import { type Json, serialize, snapshotCredentials } from "./json.js";
import { scopeKey, viewKey } from "./offline-key.js";
import {
  newViewToken,
  type StagedPrefix,
  stageBootstrap,
  type ViewParts,
} from "./offline-store.js";
import {
  type OfflineWatchOptions,
  type RemovableSubscription,
  startOfflineWatch,
} from "./offline-watch.js";
import { compareKeys, type Frozen, type LocalQuery, orderKey, select } from "./projection-read.js";
import {
  type CallError,
  counter,
  decimalCounter,
  httpInfo,
  invalidResponse,
  parseWireObject,
  transportError,
} from "./protocol.js";

export type { LocalQuery } from "./projection-read.js";

import { defaultMaxWatchEventBytes, readErrorText } from "./sse.js";
import { credentialsUnavailable, startWatch, type WatchSnapshot, watchHistory } from "./watch.js";

/** Only complete cuts reach the observer or become available offline. */
export interface ProjectionView<Row extends object> {
  readonly cursor: string;
  readonly count: number;
  readonly rows: readonly (readonly [string, Frozen<Row>])[];
  get(key: string): Frozen<Row> | undefined;
  read(query?: LocalQuery<Row>): readonly (readonly [string, Frozen<Row>])[];
}

interface ProjectionClientOptions extends ClientOptions {
  /** Committed rows per offline scope and across this origin's projections. */
  budget?: { scopeRows?: number; totalRows?: number };
}

export interface ProjectionOptions<Row extends object>
  extends ProjectionClientOptions,
    Omit<OfflineWatchOptions<ProjectionView<Row>, never>, "version"> {
  name: string;
  args: Record<string, string>;
  version: number;
  /** A non-secret ID. Change it when the account's visible fields change. */
  visibility: string;
  /** Abort this session before changing the account or deployment. */
  signal: AbortSignal;
  mode?: "live" | "once" | "cached";
  /** Incomplete pages report work, never rows or an uncommitted cursor. */
  onProgress?: (progress: { phase: "bootstrap" | "delta"; examined: number }) => void;
  storage?: "indexeddb" | "memory";
  /** Repack changed buckets even for scalar substitutions, including after a restart. */
  scrubReplacements?: boolean;
  limit?: number;
  maxRows?: number;
  maxBytes?: number;
}

// Assign keys to stable buckets so inserts and deletions never shift the
// rest of a route. Buckets are only a local write optimization.
const small = 255;
const large = 2047;
function bucket(key: string, mask: number) {
  let n = 0;
  for (let i = 0; i < key.length; i++) n = (Math.imul(n, 31) + key.charCodeAt(i)) | 0;
  n ^= n >>> 16;
  return (n ^ (n >>> 7)) & mask;
}

// Large multi-page downloads can persist complete runs while the server
// scans the suffix. Boundaries are derived from currently visible rows and
// never stored as keys: deleting a row cannot leave its name in an index.
const width = 48;
type Range = { part: number; first: string; last: string };
function locate(ranges: Range[], key: string) {
  let lo = 0,
    hi = ranges.length;
  if (!hi || compareKeys(key, (ranges[hi - 1] as Range).last) > 0) return hi;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (compareKeys(key, (ranges[mid] as Range).last) <= 0) hi = mid;
    else lo = mid + 1;
  }
  return lo;
}
function bounds<T>(part: number, rows: Map<string, T>): Range {
  let ordered = true;
  let first: string | undefined, last: string | undefined;
  for (const key of rows.keys()) {
    const encoded = orderKey(key);
    if (first === undefined || compareKeys(encoded, first) < 0) first = encoded;
    if (last === undefined || compareKeys(encoded, last) > 0) last = encoded;
    else ordered = false;
  }
  if (first === undefined || last === undefined) throw new Error("Missing projection block");
  if (!ordered) {
    const sorted = [...rows].sort(([a], [b]) => compareKeys(orderKey(a), orderKey(b)));
    rows.clear();
    for (const [k, v] of sorted) rows.set(k, v);
  }
  return { part, first, last };
}

function freeze<T>(value: T): T {
  if (value && typeof value === "object" && !Object.isFrozen(value)) {
    Object.freeze(value);
    for (const key in value) if (Object.hasOwn(value, key)) freeze(value[key]);
  }
  return value;
}

// Scalar edits can leave a packed base intact. A withdrawal must also
// physically remove the old value, including any previous nested fields.
function withdraws(old: object, next: Record<string, unknown> | null) {
  if (!next) return true;
  return Object.keys(old).some((key) => {
    const field = (old as Record<string, unknown>)[key];
    return (
      !Object.hasOwn(next, key) ||
      (field !== next[key] && (typeof field === "object" || typeof next[key] !== typeof field))
    );
  });
}

const utf8 = new TextEncoder();
function byteLength(text: string) {
  return /[^ -~]/.test(text) ? utf8.encode(text).byteLength : text.length;
}
const cursorPattern = /^[\w-]{1,8192}$/;
function budget(n: number, max = Number.MAX_SAFE_INTEGER) {
  if (!Number.isSafeInteger(n) || n < 1 || n > max)
    throw new RangeError("Invalid projection limit");
  return n;
}

/** Follow a declared equality slice and atomically replace its saved offline view. */
export function watchProjection<Row extends object = Record<string, Json>>(
  options: ProjectionOptions<Row>,
): RemovableSubscription<ProjectionView<Row>> {
  const { db, module, name, signal, visibility } = options;
  const identity = new AbortController();
  const endpoint = normalizeEndpoint(options.endpoint);
  const scope = scopeKey(endpoint, db, module, options.scope);
  const version = budget(options.version, 0xffff_ffff);
  const limit = budget(options.limit ?? 256, 256);
  const scopeRows = budget(options.budget?.scopeRows ?? 200_000);
  const totalRows = budget(options.budget?.totalRows ?? 500_000);
  const limitRows = budget(options.maxRows ?? 10_000);
  const maxRows =
    options.storage === "memory" ? limitRows : Math.min(limitRows, scopeRows, totalRows);
  const maxBytes = budget(options.maxBytes ?? 16 * 1024 * 1024);
  const maxWatchEventBytes = budget(options.maxWatchEventBytes ?? defaultMaxWatchEventBytes);
  const request = options.fetch ?? globalThis.fetch.bind(globalThis);
  const payload = serialize({ args: options.args });
  const { args } = JSON.parse(payload);
  if (
    typeof visibility !== "string" ||
    !visibility ||
    typeof name !== "string" ||
    !name ||
    !args ||
    typeof args !== "object" ||
    Array.isArray(args) ||
    !Object.values(args).every((value) => typeof value === "string")
  ) {
    throw new TypeError("Expected a named projection and string equality arguments");
  }
  const key = `projection:${viewKey(serialize([version, visibility]), name, payload)}`;
  type View = ProjectionView<Row>;
  type Pair = View["rows"][number];
  type Block = Map<string, Pair>;
  type Cut = {
    base?: string | undefined;
    mask: number;
    layout?: string | undefined;
    baseLayout?: string | undefined;
    ranges?: Range[] | undefined;
    prefix?: (() => Promise<StagedPrefix | undefined> | undefined) | undefined;
    changed: Set<number>;
    edits?: Map<number, Set<string> | null>;
    blocks: Map<number, Block>;
    bytes: number;
  };
  const cuts = new WeakMap<View, Cut>();
  function publish(cursor: string, count: number, cut: Cut): View {
    // All maps in a published cut are immutable. Subsequent edits copy
    // only touched blocks, even when a caller retains the old view.
    let rows: View["rows"] | undefined;
    function* blocks() {
      if (cut.ranges) {
        for (const range of cut.ranges) {
          const block = cut.blocks.get(range.part);
          if (block) yield block;
        }
      } else yield* cut.blocks.values();
    }
    // Parsed rows stay private until a caller reads them. Freeze the
    // selected rows on first use, including values reached through get().
    function expose(pair: Pair): Pair {
      freeze(pair[1]);
      return Object.freeze(pair);
    }
    const value = Object.freeze({
      cursor,
      count,
      get rows() {
        if (!rows) {
          const all = new Array<Pair>(count);
          let i = 0;
          for (const block of blocks()) for (const pair of block.values()) all[i++] = expose(pair);
          rows = Object.freeze(all);
        }
        return rows;
      },
      get(key: string) {
        if (key.length > 1022) return;
        const part = cut.ranges
          ? cut.ranges[locate(cut.ranges, orderKey(key))]?.part
          : bucket(key, cut.mask);
        return part === undefined ? undefined : freeze(cut.blocks.get(part)?.get(key)?.[1]);
      },
      read(query?: LocalQuery<Row>) {
        const selected = select<Row>(blocks(), count, query, !!cut.ranges);
        for (const pair of selected) expose(pair);
        return selected;
      },
    });
    cuts.set(value, cut);
    return value;
  }
  // Each non-empty fragment contributes one comma per row. The enclosing
  // array costs one more byte, or two when there are no rows.
  function size(block: unknown[]) {
    return byteLength(JSON.stringify(block)) - 1;
  }
  const parts: ViewParts<View> = {
    scopeRows,
    totalRows,
    staged(view) {
      const cut = cuts.get(view);
      if (!cut?.prefix) return;
      const finish = cut.prefix;
      cut.prefix = undefined;
      return finish();
    },
    changed(header, previous) {
      if (
        header &&
        typeof header === "object" &&
        "base" in header &&
        header.base === previous.cursor &&
        "changed" in header &&
        Array.isArray(header.changed) &&
        "mask" in header &&
        header.mask === cuts.get(previous)?.mask &&
        (header.mask !== 0 ||
          ("baseLayout" in header && header.baseLayout === cuts.get(previous)?.layout)) &&
        header.changed.length <= large + 1 &&
        header.changed.every(
          (i) => Number.isSafeInteger(i) && i >= 0 && (header.mask === 0 || i <= large),
        )
      )
        return header.changed;
      return;
    },
    read(header, payload, previous, changed) {
      if (
        !header ||
        typeof header !== "object" ||
        !("cursor" in header) ||
        !("count" in header) ||
        !("mask" in header) ||
        (header.mask !== small && header.mask !== large && header.mask !== 0) ||
        typeof header.cursor !== "string" ||
        !cursorPattern.test(header.cursor) ||
        typeof header.count !== "number" ||
        header.count > maxRows
      )
        return;
      const layout =
        "layout" in header && typeof header.layout === "string" ? header.layout : undefined;
      if (!header.mask && !layout) return;
      const prior = previous && changed ? cuts.get(previous) : undefined;
      const blocks = new Map(prior?.blocks);
      let count = prior && previous ? previous.count : 0;
      let bytes = prior?.bytes ?? 1;
      if (changed)
        for (const i of changed) {
          const old = blocks.get(i);
          if (!old) continue;
          count -= old.size;
          bytes -= size([...old.values()]);
          blocks.delete(i);
        }
      for (const raw of payload) {
        if (!Array.isArray(raw)) return;
        const part = header.mask ? raw : raw[1];
        if (!Array.isArray(part) || !part.length) return;
        if (!header.mask && (!Number.isSafeInteger(raw[0]) || raw[0] < 0 || raw.length !== 2))
          return;
        const packed = Array.isArray(part[0]);
        const rows = packed ? part : [part];
        bytes += size(rows);
        let slot: number | undefined;
        for (const pair of rows) {
          if (!Array.isArray(pair) || pair.length !== 2) return;
          const [k, v] = pair;
          if (typeof k !== "string" || !v || typeof v !== "object" || Array.isArray(v)) return;
          const i: number = header.mask ? bucket(k, header.mask) : raw[0];
          if (
            slot === undefined &&
            ((packed && blocks.has(i)) || (changed && !changed.includes(i)))
          )
            return;
          slot ??= i;
          if (slot !== i) return;
          let block = blocks.get(i);
          if (!block) {
            block = new Map();
            blocks.set(i, block);
          }
          const old = block.get(k);
          if (old) {
            if (packed) return;
            bytes -= size([old]);
          } else count++;
          block.set(k, pair as unknown as Pair);
        }
      }
      if (count !== header.count || count > maxRows || Math.max(bytes, 2) > maxBytes) return;
      let ranges: Range[] | undefined;
      if (!header.mask) {
        const updated = changed && new Set(changed);
        ranges = prior?.ranges?.filter((r) => !updated?.has(r.part)) ?? [];
        for (const i of changed ?? blocks.keys()) {
          const block = blocks.get(i);
          if (block) ranges.push(bounds(i, block));
        }
        ranges.sort((a, b) => compareKeys(a.first, b.first));
        let end: string | undefined;
        for (const range of ranges) {
          if (end !== undefined && compareKeys(end, range.first) >= 0) return;
          end = range.last;
        }
      }
      return publish(header.cursor, count, {
        layout,
        ranges,
        blocks,
        bytes,
        mask: header.mask,
        changed: new Set(),
      });
    },
    write(view, previous, staged) {
      const cut = cuts.get(view);
      if (!cut) throw new Error("Missing projection data");
      // Read the preference under the same lock as the write. A subsequent
      // owner cannot silently leave old scalars behind. Switching an existing
      // view to this policy must also remove earlier packed values.
      const wasScrubbing =
        !!previous &&
        typeof previous === "object" &&
        "scrubReplacements" in previous &&
        previous.scrubReplacements === true;
      const scrub = wasScrubbing || options.scrubReplacements === true;
      // A coalesced save, eviction or peer can leave disk at a different
      // cursor. Only apply sparse writes to the exact baseline.
      const replace = !(
        (!scrub || wasScrubbing) &&
        cut.base &&
        previous &&
        typeof previous === "object" &&
        "cursor" in previous &&
        cut.base === previous.cursor &&
        "mask" in previous &&
        cut.mask === previous.mask &&
        // Equal cursors need not have equal block boundaries after a peer
        // downloads the same rows through a different repair sequence.
        (cut.mask !== 0 || ("layout" in previous && cut.baseLayout === previous.layout))
      );
      const parts = new Map<number, Pair[]>();
      const edits = new Map<number, Pair[]>();
      for (const i of replace && !staged ? cut.blocks.keys() : cut.changed) {
        const block = cut.blocks.get(i);
        const keys = !replace && !scrub && cut.edits?.get(i);
        if (block && keys) {
          const rows: Pair[] = [];
          for (const key of keys) {
            const row = block.get(key);
            if (!row) throw new Error("Missing projection edit");
            rows.push(row);
          }
          edits.set(i, rows);
        } else parts.set(i, block ? [...block.values()] : []);
      }
      const header = {
        cursor: view.cursor,
        count: view.count,
        mask: cut.mask,
        ...(cut.layout && { layout: cut.layout, ...(!replace && { baseLayout: cut.baseLayout }) }),
        ...(scrub && { scrubReplacements: true }),
        ...(!replace && { base: cut.base, changed: [...cut.changed] }),
      };
      return { header, replace, parts, edits, ordered: !cut.mask };
    },
  };
  function resumeFromCache({ history }: WatchSnapshot<View>) {
    if (!history) return false;
    Object.freeze(history);
    return true;
  }
  return startOfflineWatch<View, never>(
    scope,
    key,
    identity.signal,
    (session) => !session.aborted && !signal.aborted,
    (observer, erase, behindView, initial, lease) => {
      let committed = initial;
      let staged: Map<number, Block>;
      let staging: ReturnType<typeof stageBootstrap> | undefined;
      let ranges: Range[] | undefined;
      let submitted: number;
      let incomingBytes: number;
      let nextPart: number;
      let count: number;
      let mask: number;
      let changed: Set<number>;
      let edits: Map<number, Set<string> | null>;
      let bytes: number;
      let base: string | null;
      let history: WatchSnapshot<View>["history"];
      let revision: bigint;
      let kind: "bootstrap" | "delta";
      let examinedSoFar = 0;

      async function open(abort: AbortSignal) {
        const prior = committed && cuts.get(committed.value);
        mask = prior?.mask ?? small;
        staged = new Map(prior?.blocks);
        staging = !prior && lease ? stageBootstrap(lease, abort) : undefined;
        ranges = prior?.ranges?.slice();
        submitted = 0;
        incomingBytes = 1;
        nextPart = 0;
        if (ranges) for (const { part } of ranges) nextPart = Math.max(nextPart, part + 1);
        count = committed?.value.count ?? 0;
        changed = new Set();
        edits = new Map();
        bytes = prior?.bytes ?? 1;
        base = committed?.value.cursor ?? null;
        history = committed?.history;
        revision = committed?.revision ?? 0n;
        kind = base ? "delta" : "bootstrap";
        examinedSoFar = 0;
        const discovery = await request(new URL("v1/protocol", endpoint), {
          signal: abort,
          redirect: "error",
          cache: "no-store",
        });
        if (!discovery.ok) return discovery;
        const raw = await readErrorText(discovery.body, abort, maxWatchEventBytes);
        const wire = discovery.headers.get("x-flower-protocol-version");
        let supported = false;
        try {
          const info = parseWireObject(raw);
          supported =
            (wire === null || wire === "1") &&
            counter(info, "version") === 1n &&
            Array.isArray(info.capabilities) &&
            info.capabilities.includes("projection_v1");
        } catch {
          // A malformed discovery reply cannot authorize sending credentials.
        }
        if (!supported)
          return Response.json(
            { ok: false, code: "projection_unsupported", message: "Expected projection_v1" },
            { status: 400 },
          );
        abort.throwIfAborted();
        let credentials: Json | undefined;
        try {
          credentials = snapshotCredentials(options.credentials?.());
        } catch (error) {
          identity.abort(credentialsUnavailable);
          throw error;
        }
        abort.throwIfAborted();
        const body = serialize({
          db,
          module,
          name,
          args,
          version: 1,
          projection_version: version,
          limit,
          cursor: base,
          live: true,
          ...(credentials !== undefined && { credentials }),
        });
        // Resume replaces null with a quoted cursor of up to 8 KiB.
        const reserve = 8192 - (base?.length ?? 2);
        if (utf8.encode(body).byteLength + reserve > 32768)
          return Response.json(
            {
              ok: false,
              code: "projection_request_too_large",
              message: "Reserve room for a resume cursor",
            },
            { status: 400 },
          );
        return request(new URL("v1/projection", endpoint), {
          method: "POST",
          redirect: "error",
          signal: abort,
          headers: { "content-type": "application/json", accept: "text/event-stream" },
          body,
        });
      }
      function decode(
        type: string,
        text: string,
        response: Response,
        first: boolean,
      ): WatchSnapshot<View> | CallError<never> | Promise<void> | undefined {
        const page = parseWireObject(text);
        if (counter(page, "version") !== 1n) throw new Error("Unsupported projection protocol");
        if (type === "error") {
          const status = Number(counter(page, "status"));
          const denied = status === 401 || status === 403;
          return {
            kind: denied ? "authorization" : "server",
            ...httpInfo({ status, headers: response.headers }),
            code: "projection_interrupted",
            message: "Projection stream ended",
            execution: "not_started",
            retryable: status === 429 || status >= 500,
          };
        }
        if (type !== "projection") throw new Error("Unexpected projection event");
        if (page.kind === "reset") {
          if (page.reason === "retry")
            return transportError(
              new Error("Projection changed during refresh"),
              "unknown",
              response,
            );
          if (!["expired", "scope", "invalid"].includes(String(page.reason)))
            throw new Error("Invalid reset");
          erase();
          return {
            ...invalidResponse("Reopen the projection from a fresh snapshot"),
            code: `projection_${page.reason}`,
          };
        }
        const next = BigInt(decimalCounter(page.revision));
        const cut = watchHistory(page);
        const examined = Number(counter(page, "examined"));
        const { cursor, complete, shared } = page;
        const compact = shared !== undefined || page.keys !== undefined;
        const changes = compact ? page.keys : page.changes;
        if (
          !cut ||
          (history && (cut.group !== history.group || cut.incarnation !== history.incarnation)) ||
          page.kind !== kind ||
          page.base !== base ||
          next < revision ||
          (kind === "delta" && next === committed?.revision && examined > 0) ||
          typeof cursor !== "string" ||
          cursor === base ||
          !cursorPattern.test(cursor) ||
          typeof complete !== "boolean" ||
          examined > limit ||
          (!complete && !examined) ||
          !Array.isArray(changes) ||
          changes.length > examined
        ) {
          throw new Error("Inconsistent projection page");
        }
        let extra = 0;
        if (compact) {
          if (
            kind !== "bootstrap" ||
            page.changes !== undefined ||
            changes.length < 2 ||
            !shared ||
            typeof shared !== "object" ||
            Array.isArray(shared)
          )
            throw new Error("Invalid compact projection page");
          // Charge the expanded pairs. Each key adds two brackets, a comma
          // and the shared value. Serialize that value just once per page.
          const length = byteLength(JSON.stringify(shared));
          if (length > 4096) throw new Error("Oversized shared projection row");
          extra = (length + 3) * changes.length;
        }
        if (staging && !base && !complete) {
          mask = 0;
          ranges = [];
        }
        const seen = new Set<string>();
        if (changes.length) {
          const added = size(changes) + extra;
          bytes += added;
          if (staging) incomingBytes += added;
        }
        for (const change of changes) {
          const pair = compact ? [change, shared] : change;
          if (!Array.isArray(pair) || pair.length !== 2)
            throw new Error("Invalid projection change");
          const [k, v] = pair;
          if (typeof k !== "string" || k.length > 1022) throw new Error("Invalid projection key");
          const encoded = orderKey(k);
          if (
            encoded.length > 1022 ||
            seen.has(k) ||
            (v !== null && (typeof v !== "object" || Array.isArray(v)))
          )
            throw new Error("Invalid projected row");
          seen.add(k);
          let slot: number;
          let pos = 0;
          if (ranges) {
            pos = locate(ranges, encoded);
            if (pos === ranges.length) {
              if (v === null) {
                bytes -= size([pair]);
                continue;
              }
              const tail = ranges[pos - 1];
              if (tail && (staged.get(tail.part)?.size ?? width) < width) {
                pos--;
                if (kind === "bootstrap") tail.last = encoded;
                else ranges[pos] = { ...tail, last: encoded };
              } else ranges.push({ part: nextPart++, first: encoded, last: encoded });
            }
            slot = (ranges[pos] as Range).part;
            if (kind === "bootstrap" && slot < submitted) changed.add(slot);
          } else slot = bucket(k, mask);
          // Bootstrap owns every staged block. A delta shares old blocks
          // with the last published cut until the first edit to each one.
          let block = staged.get(slot);
          if (!block || (kind === "delta" && !changed.has(slot))) {
            block = new Map(block);
            staged.set(slot, block);
            changed.add(slot);
          }
          const old = block.get(k);
          if (old) {
            bytes -= size([old]);
            count--;
          }
          if (kind === "delta" && edits.get(slot) !== null) {
            if (!v || (old && withdraws(old[1], v))) edits.set(slot, null);
            else {
              const keys = edits.get(slot) ?? new Set<string>();
              keys.add(k);
              edits.set(slot, keys);
            }
          }
          if (v === null) {
            block.delete(k);
            bytes -= size([pair]);
            if (ranges && old) {
              if (!block.size) ranges.splice(pos, 1);
              else ranges[pos] = bounds(slot, block);
            }
          } else {
            block.set(k, pair as unknown as Pair);
            count++;
            if (ranges && !old) {
              const range = ranges[pos] as Range;
              if (block.size > 2 * width) {
                // A long run of insertions into an existing interval must
                // not turn a future field removal into an unbounded rewrite.
                const rows = [...block].sort(([a], [b]) => compareKeys(orderKey(a), orderKey(b)));
                const left = new Map(rows.slice(0, width));
                const right = new Map(rows.slice(width));
                const id = nextPart++;
                staged.set(slot, left);
                staged.set(id, right);
                ranges.splice(pos, 1, bounds(slot, left), bounds(id, right));
                changed.add(id);
                edits.set(slot, null);
                edits.set(id, null);
              } else if (encoded !== range.last) ranges[pos] = bounds(slot, block);
            }
          }
        }
        if (count > maxRows || Math.max(bytes, 2) > maxBytes)
          throw new Error("Projection exceeds local budget");
        // A small download avoids thousands of tiny writes. Split once
        // when the average block exceeds 64 rows, before the next commit.
        if (mask === small && count > 16384) {
          mask = large;
          changed.clear();
          edits.clear();
          const blocks = staged;
          staged = new Map();
          for (const rows of blocks.values())
            for (const row of rows.values()) {
              const k = row[0];
              const i = bucket(k, mask);
              let block = staged.get(i);
              if (!block) {
                block = new Map();
                staged.set(i, block);
                changed.add(i);
              }
              block.set(k, row);
            }
        }
        history = cut;
        revision = next;
        base = cursor;
        if (!complete) {
          // Stage only sealed blocks, keeping one partial tail. Later repairs
          // to a submitted block remain in changed for the final transaction.
          let wait: Promise<void> | undefined;
          if (
            staging &&
            (incomingBytes > Math.min(maxBytes, 16 * 1024 * 1024) ||
              examinedSoFar + examined > maxRows)
          ) {
            staging.discard();
            staging = undefined;
          }
          if (staging && ranges && nextPart - submitted > 24) {
            const batch: Pair[][] = [];
            while (submitted + 1 < nextPart && batch.length < 24) {
              const block = staged.get(submitted);
              if (!block?.size) break;
              batch.push([...block.values()]);
              changed.delete(submitted++);
            }
            if (batch.length) wait = staging.append(batch);
          }
          examinedSoFar += examined;
          options.onProgress?.({ phase: kind, examined: examinedSoFar });
          return wait;
        }
        examinedSoFar = 0;
        kind = "delta";
        // Reauthorization can give an unchanged cut a fresh cursor. No
        // need to clone the route and rewrite IndexedDB on every heartbeat.
        if (!first && committed?.revision === revision) return;
        for (const i of changed) if (!staged.get(i)?.size) staged.delete(i);
        const value = publish(cursor, count, {
          base: committed?.value.cursor,
          layout: ranges ? newViewToken() : undefined,
          baseLayout: committed && cuts.get(committed.value)?.layout,
          prefix: staging?.finish,
          ranges,
          blocks: staged,
          mask,
          changed,
          edits,
          bytes,
        });
        staging = undefined;
        ranges = ranges?.slice();
        staged = new Map(staged);
        changed = new Set();
        edits = new Map();
        committed = { value, history: Object.freeze(history), revision, reset: first };
        return { ...committed };
      }
      return startWatch<View, never>(open, identity.signal, { ...observer, behindView }, erase, {
        maxWatchEventBytes,
        decode,
      });
    },
    {
      resumeFromCache,
      refreshOnProjection: options.storage !== "memory" && options.mode !== "once",
      parts,
      mode: options.mode ?? "live",
      memory: options.storage === "memory",
      onState: options.onState,
      ...(options.onError && { onError: options.onError }),
      ...(options.onStorageError && { onStorageError: options.onStorageError }),
    },
    signal,
  );
}

interface Declaration {
  version: number;
  args: object;
  row: object;
}
type Calls<C extends { [P in keyof C]: Declaration }> = {
  [P in keyof C]: { args: C[P]["args"]; result: C[P]["row"]; errors: never };
};
type Version<C extends { [P in keyof C]: Declaration }, K extends keyof C> = {
  [P in K]: (version: C[P]["version"]) => void;
}[K] extends (version: infer V) => void
  ? V
  : never;

/** Bind the Projections interface generated by cargo flower contract typescript. */
export function createProjections<C extends { [P in keyof C]: Declaration }>(
  client: ProjectionClientOptions,
) {
  return {
    watch<K extends Extract<keyof C, string>>(
      name: K,
      args: NoInfer<Args<Calls<C>, K>>,
      options: Omit<
        ProjectionOptions<C[K]["row"]>,
        keyof ProjectionClientOptions | "args" | "name" | "version"
      > & { version: NoInfer<Version<C, K>> },
    ) {
      return watchProjection<C[K]["row"]>({
        ...client,
        ...options,
        name,
        args: args as Record<string, string>,
        version: options.version as number,
      });
    },
  };
}
