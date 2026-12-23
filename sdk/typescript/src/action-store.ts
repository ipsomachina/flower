import {
  type ActionDecision,
  isActionDecision,
  isRetryIdentity,
  isScopedKey,
  type RetryIdentity,
  retryIdentityRegressed,
  usableIdentity,
} from "./action-protocol.js";
import { checkedEntityVersion, type EntityVersion, parseSortedJson } from "./json.js";
import { decimalCounter, type ReadToken, readToken } from "./protocol.js";

/** Only data crossing this boundary may be written to the journal. */
interface ActionInput {
  scope: string;
  id: string;
  alias: string;
  contract: string;
  argsJson: string;
  digest: string;
  precondition?: string;
  expectedIncarnation?: string;
  expectedEntityVersion?: EntityVersion;
  intentId?: string;
  orderKey?: string;
}

type ActionStatus =
  | "queued"
  | "sending"
  | "retry"
  | "auth"
  | "confirmed"
  | "rejected"
  | "verify"
  | "blocked"
  | "retired"
  | "cancelled";

export interface StoredAction extends ActionInput {
  version: number;
  birth: string;
  sequence: number;
  generation: number;
  source?: RetryIdentity;
  key?: string;
  attempts: number;
  uncertainBeforeSend?: boolean;
  neverSentBeforeSend?: true;
  nextAt?: number;
  status: ActionStatus;
  certainty: "never-sent" | "not-executed" | "unknown" | "decided";
  reason: string;
  receipt?: ActionDecision;
  proof?: string;
  proofToken?: ReadToken;
}

export interface ActionPageOptions {
  after?: number;
  limit?: number;
}

export const actionLimits = {
  entries: 4096,
  bytes: 32 * 1024 * 1024,
  page: 100,
  defaultPageSize: 32,
  dispatches: 4,
} as const;

const DATABASE = "flower.offline-actions";
const SCHEMA_VERSION = 5;
const BINDINGS = "bindings";
const RECORDS = "records";
const META = "scopes";
const states = [
  "queued",
  "sending",
  "retry",
  "auth",
  "confirmed",
  "rejected",
  "verify",
  "blocked",
  "retired",
  "cancelled",
];
const certainties = ["never-sent", "not-executed", "unknown", "decided"];

type Guard = () => boolean;
const allowed = () => true;
function guard(current: Guard) {
  if (!current()) throw new Error("Action session changed");
}

interface Envelope {
  scope: string;
  id: string;
  sequence: number;
  intentId?: string;
  /** Present only while this row blocks later actions in its lane. */
  lane?: string;
  /** Present only for runnable heads. An expired sending lease is runnable. */
  due?: number;
  data: StoredAction;
  checksum: number;
  bytes: number;
  /** Capacity for binding a key, claiming, blocking and retiring this particular row. */
  reserved: number;
  header: string;
  quarantined?: true;
}

export interface ActionGate {
  reason: string;
  nextAt: number;
  failures: number;
  /** A shorter server floor which survives an early credential refresh. */
  retryAfterUntil?: number;
}

interface ScopeProbe {
  generation: string;
  identity?: RetryIdentity;
  gate?: ActionGate;
}

interface DispatchLease {
  id: string;
  birth: string;
  generation: number;
  until: number;
}

interface Scope {
  integrity?: number;
  generation?: string;
  dispatches?: DispatchLease[];
  gate?: ActionGate;
  count: number;
  bytes: number;
  last: number;
  identity?: RetryIdentity;
}

let connection: Promise<IDBDatabase> | undefined;
function open(): Promise<IDBDatabase> {
  if (connection) return connection;
  const opening = new Promise<IDBDatabase>((resolve, reject) => {
    const req = indexedDB.open(DATABASE, SCHEMA_VERSION);
    let abandoned = false;
    const fail = () => {
      abandoned = true;
      clearTimeout(timer);
      reject(new Error("Cannot open the offline action journal"));
    };
    const timer = setTimeout(fail, 5_000);
    req.onerror = req.onblocked = fail;
    req.onupgradeneeded = ({ oldVersion }) => {
      if (abandoned || (oldVersion !== 0 && oldVersion !== 4)) {
        req.transaction?.abort();
        return;
      }
      clearTimeout(timer);
      const duePath = ["scope", "data.contract", "due", "sequence"];
      // Fence older workers without rewriting the immutable commands from v4.
      // An earlier preview used the same version with an incompatible index.
      if (oldVersion === 4) {
        const tx = req.transaction;
        if (!tx) throw new Error("Missing journal upgrade transaction");
        const path = tx.objectStore(RECORDS).index("due").keyPath;
        if (
          !Array.isArray(path) ||
          path.length !== duePath.length ||
          path.some((v, i) => v !== duePath[i])
        ) {
          tx.abort();
        }
        return;
      }
      const db = req.result;
      const records = db.createObjectStore(RECORDS, { keyPath: ["scope", "id"] });
      records.createIndex("page", ["scope", "sequence"], { unique: true });
      records.createIndex("intent", ["scope", "intentId"], { unique: true });
      records.createIndex("lane", ["scope", "lane", "sequence"]);
      records.createIndex("status", ["scope", "data.status", "sequence"]);
      // Share ordering across contracts, but select this worker's commands before the batch limit.
      records.createIndex("due", duePath);
      db.createObjectStore(META);
      db.createObjectStore(BINDINGS);
    };
    req.onsuccess = () => {
      clearTimeout(timer);
      const db = req.result;
      if (abandoned) {
        db.close();
        return;
      }
      db.onversionchange = db.onclose = () => {
        if (connection === opening) connection = undefined;
        db.close();
      };
      resolve(db);
    };
  });
  connection = opening;
  void opening.catch(() => {
    if (connection === opening) connection = undefined;
  });
  return opening;
}

function read<T>(req: IDBRequest<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(new Error("Action journal request failed"));
  });
}

async function transaction<T>(
  mode: IDBTransactionMode,
  work: (tx: IDBTransaction) => Promise<T>,
): Promise<T> {
  const db = await open();
  const tx = db.transaction(
    [META, RECORDS, BINDINGS],
    mode,
    mode === "readwrite" ? { durability: "strict" } : {},
  );
  const done = new Promise<void>((resolve, reject) => {
    tx.oncomplete = () => resolve();
    tx.onabort = () => reject(new Error("Action journal transaction aborted"));
  });
  // An individual put can succeed even if quota/disk failure aborts the commit.
  try {
    const [value] = await Promise.all([work(tx), done]);
    return value;
  } catch (error) {
    try {
      tx.abort();
    } catch {
      /* Already settled. */
    }
    throw error;
  }
}

function uint(n: unknown): n is number {
  return typeof n === "number" && Number.isSafeInteger(n) && n >= 0;
}
function name(s: unknown): s is string {
  return typeof s === "string" && s.length > 0;
}

function validGate(gate: ActionGate) {
  return (
    gate &&
    name(gate.reason) &&
    uint(gate.nextAt) &&
    uint(gate.failures) &&
    (gate.retryAfterUntil === undefined ||
      (uint(gate.retryAfterUntil) && gate.retryAfterUntil <= gate.nextAt))
  );
}

function hardDeadline(gate: ActionGate) {
  return gate.reason === "retry_after" ? gate.nextAt : (gate.retryAfterUntil ?? 0);
}

function mergeGate(
  previous: ActionGate | undefined,
  incoming: ActionGate,
  now: number,
): ActionGate {
  if (!previous || previous.nextAt <= now) return incoming;
  const winner = previous.nextAt >= incoming.nextAt ? previous : incoming;
  const hard = Math.max(hardDeadline(previous), hardDeadline(incoming));
  if (hard <= now) return winner;
  if (hard === winner.nextAt)
    return { reason: "retry_after", nextAt: hard, failures: winner.failures };
  return { ...winner, retryAfterUntil: hard };
}

async function meta(tx: IDBTransaction, scope: string): Promise<Scope> {
  const m = await read(tx.objectStore(META).get(scope));
  if (m === undefined) {
    // Missing accounting/identity evidence must never make an existing scope look fresh.
    if (
      (await read(tx.objectStore(RECORDS).getKey(range([scope])))) ||
      (await read(tx.objectStore(BINDINGS).getKey(range([scope]))))
    )
      throw new Error("Missing action journal metadata");
    return { count: 0, bytes: 0, last: 0 };
  }
  if (
    !m ||
    typeof m !== "object" ||
    (m.generation !== undefined && !name(m.generation)) ||
    (m.dispatches !== undefined &&
      (!Array.isArray(m.dispatches) ||
        m.dispatches.length > actionLimits.dispatches ||
        !m.dispatches.every(
          (l: DispatchLease) =>
            l && name(l.id) && name(l.birth) && uint(l.generation) && uint(l.until),
        ))) ||
    (m.gate !== undefined && !validGate(m.gate)) ||
    !uint(m.last) ||
    !uint(m.bytes) ||
    !uint(m.count) ||
    m.last < m.count ||
    (m.identity !== undefined && (!isRetryIdentity(m.identity) || !usableIdentity(m.identity)))
  ) {
    throw new Error("Invalid action journal metadata");
  }
  if (m.integrity !== inventory(scope, m))
    throw new Error("Invalid action journal accounting or delivery metadata");
  return m;
}

function inventory(scope: string, m: Scope) {
  return fingerprintText(
    JSON.stringify([
      scope,
      m.count,
      m.bytes,
      m.last,
      m.generation,
      m.identity,
      m.gate,
      m.dispatches,
    ]),
  ).checksum;
}

function saveScope(tx: IDBTransaction, scope: string, m: Scope) {
  tx.objectStore(META).put({ ...m, integrity: inventory(scope, m) }, scope);
}

function range(prefix: string[]) {
  // A string followed by NUL is its least strictly greater string.
  const upper = [...prefix.slice(0, -1), `${prefix.at(-1)}\0`];
  return IDBKeyRange.bound(prefix, upper, false, true);
}

function terminal(r: StoredAction) {
  return (
    r.status === "confirmed" ||
    r.status === "rejected" ||
    r.status === "cancelled" ||
    r.status === "retired"
  );
}

function dueAt(r: StoredAction) {
  if (r.status === "queued") return r.nextAt ?? 0;
  if (r.status === "retry" || r.status === "sending" || r.status === "auth") return r.nextAt;
  return undefined;
}

function validInput(r: ActionInput) {
  if (
    ![r.scope, r.id, r.alias, r.contract].every(name) ||
    typeof r.digest !== "string" ||
    !/^[0-9a-f]{64}$/.test(r.digest) ||
    typeof r.argsJson !== "string" ||
    (r.intentId !== undefined && !name(r.intentId)) ||
    (r.orderKey !== undefined && !name(r.orderKey))
  )
    return false;
  try {
    if (r.precondition !== undefined) decimalCounter(r.precondition);
    if (r.expectedIncarnation !== undefined && decimalCounter(r.expectedIncarnation) === "0")
      return false;
    if (r.precondition !== undefined && r.expectedEntityVersion !== undefined) return false;
    checkedEntityVersion(r.expectedEntityVersion);
    JSON.parse(r.argsJson);
    return true;
  } catch {
    return false;
  }
}

function valid(r: StoredAction) {
  if (
    r.version !== 1 ||
    !validInput(r) ||
    !name(r.birth) ||
    !uint(r.sequence) ||
    !r.sequence ||
    !uint(r.generation) ||
    !r.generation ||
    !uint(r.attempts) ||
    !name(r.reason) ||
    !states.includes(r.status) ||
    !certainties.includes(r.certainty) ||
    (r.nextAt !== undefined && !uint(r.nextAt)) ||
    (r.proof !== undefined && !name(r.proof)) ||
    (r.receipt !== undefined && !isActionDecision(r.receipt)) ||
    (r.source !== undefined && (!isRetryIdentity(r.source) || !usableIdentity(r.source)))
  )
    return false;
  if (
    r.proofToken !== undefined &&
    (!r.proof ||
      r.status !== "confirmed" ||
      BigInt(readToken(r.proofToken).incarnation).toString(16).padStart(16, "0") !==
        r.source?.incarnation)
  )
    return false;
  if (
    r.key !== undefined &&
    (!r.source ||
      !isScopedKey(r.key) ||
      r.key !== `f1:${r.source.incarnation}:${r.source.epoch}:${r.digest}`)
  )
    return false;
  if (
    (r.certainty === "unknown" || r.certainty === "not-executed" || r.status === "sending") &&
    !r.key
  )
    return false;
  if (
    r.status === "sending" &&
    (r.certainty !== "unknown" ||
      r.nextAt === undefined ||
      typeof r.uncertainBeforeSend !== "boolean")
  )
    return false;
  if (
    r.neverSentBeforeSend !== undefined &&
    (r.status !== "sending" || r.neverSentBeforeSend !== true || r.uncertainBeforeSend !== false)
  )
    return false;
  if (r.status !== "sending" && r.uncertainBeforeSend !== undefined) return false;
  if (r.status === "queued" && r.certainty !== "never-sent") return false;
  if (r.status === "verify" && r.certainty !== "unknown") return false;
  if (r.status === "cancelled" && r.certainty !== "never-sent") return false;
  if (r.status === "retired" && r.certainty !== "not-executed") return false;
  if (r.status === "confirmed" || r.status === "rejected")
    return (
      r.certainty === "decided" &&
      r.key !== undefined &&
      r.receipt?.state === r.status &&
      (r.receipt.metadata !== undefined || !!r.proof)
    );
  return r.certainty !== "decided" && r.receipt === undefined && r.proof === undefined;
}

// Checksum the entire stored action, including its delivery certainty, to detect corruption.
function fingerprint(r: StoredAction) {
  return fingerprintText(JSON.stringify(r, (_, v) => (typeof v === "bigint" ? `#bigint:${v}` : v)));
}

function fingerprintText(json: string) {
  const bytes = new TextEncoder().encode(json);
  let hash = 0x811c9dc5;
  for (const byte of bytes) hash = Math.imul(hash ^ byte, 0x01000193);
  return { bytes: bytes.length, checksum: hash >>> 0 };
}

function pack(r: StoredAction, head: boolean, reserved?: number): Envelope {
  const due = dueAt(r);
  const stamp = fingerprint(r);
  return seal({
    scope: r.scope,
    id: r.id,
    sequence: r.sequence,
    data: r,
    ...stamp,
    // Reserve room at admission for the row's lifecycle, including cancellation at the cap.
    reserved: reserved ?? stamp.bytes + 1024,
    ...(r.intentId === undefined ? {} : { intentId: r.intentId }),
    ...(terminal(r) || !r.orderKey ? {} : { lane: r.orderKey }),
    ...(head && due !== undefined ? { due } : {}),
  });
}

function header(e: Omit<Envelope, "header">) {
  return JSON.stringify([e.checksum, e.due ?? null, e.reserved]);
}

function seal(e: Omit<Envelope, "header">): Envelope {
  return { ...e, header: header(e) };
}

// Read unrecognized formats only through their stable address. Do not expose
// unknown payloads, persist a guessed conversion or manufacture a new command.
function unpack(e: Envelope): StoredAction {
  try {
    const r = e.data;
    if (
      r &&
      e.quarantined === undefined &&
      e.header === header(e) &&
      uint(e.reserved) &&
      (e.due === undefined ? !!r.orderKey || dueAt(r) === undefined : e.due === dueAt(r)) &&
      e.scope === r.scope &&
      e.id === r.id &&
      e.sequence === r.sequence &&
      e.intentId === r.intentId &&
      e.lane === (terminal(r) ? undefined : r.orderKey) &&
      valid(r)
    ) {
      const expected = fingerprint(r);
      if (e.bytes === expected.bytes && e.checksum === expected.checksum) return r;
    }
  } catch {
    /* Unknown or malformed data is inspectable by opaque address. */
  }
  return unreadable(e.scope, e.id, e.sequence);
}

function unreadable(scope: string, id: string, sequence: number): StoredAction {
  return {
    scope: name(scope) ? scope : "",
    id: name(id) ? id : "",
    sequence: uint(sequence) ? sequence : 0,
    version: 0,
    generation: 0,
    birth: "",
    contract: "",
    alias: "",
    argsJson: "null",
    digest: "",
    attempts: 0,
    status: "blocked",
    certainty: "unknown",
    reason: "unreadable-envelope",
  };
}

// These small keys survive the loss of an envelope index field. The independent
// order/intent bindings never contain arguments, credentials or receipt values.
function addBindings(store: IDBObjectStore, r: StoredAction) {
  store.put(1, [r.scope, "page", r.sequence, r.id]);
  if (r.intentId) store.put(1, [r.scope, "intent", r.intentId, r.id]);
  if (r.orderKey) store.put(1, [r.scope, "lane", r.orderKey, r.sequence, r.id]);
}

interface LaneAddress {
  id: string;
  sequence: number;
}
interface LaneHead extends LaneAddress {
  consistent: boolean;
}

function matchHead(binding?: LaneAddress, indexed?: LaneAddress): LaneHead | undefined {
  if (!binding && !indexed) return undefined;
  return {
    id: binding?.id ?? indexed?.id ?? "",
    sequence: binding?.sequence ?? indexed?.sequence ?? 0,
    consistent:
      !!binding && !!indexed && binding.id === indexed.id && binding.sequence === indexed.sequence,
  };
}

async function laneHead(
  tx: IDBTransaction,
  scope: string,
  lane: string,
): Promise<LaneHead | undefined> {
  const [binding, indexed] = await Promise.all([
    read(tx.objectStore(BINDINGS).getKey(range([scope, "lane", lane]))) as Promise<
      [string, string, string, number, string] | undefined
    >,
    read(
      tx
        .objectStore(RECORDS)
        .index("lane")
        .openKeyCursor(range([scope, lane])),
    ),
  ]);
  return matchHead(
    binding && { id: binding[4], sequence: binding[3] },
    indexed ? indexedAddress(indexed) : undefined,
  );
}

function indexedAddress(cursor: IDBCursor): LaneAddress {
  return {
    id: (cursor.primaryKey as [string, string])[1],
    sequence: (cursor.key as [string, string, number])[2],
  };
}

// Both indexes sort by lane, then sequence. Stream adjacent heads so IndexedDB
// can prefetch them. Skip unrelated lanes and successors with a single seek.
async function laneAddresses(
  source: IDBObjectStore | IDBIndex,
  prefix: string[],
  lanes: readonly string[],
  address: (cursor: IDBCursor) => LaneAddress,
) {
  const found = new Map<string, LaneAddress>();
  const first = lanes[0];
  const last = lanes.at(-1);
  if (first === undefined || last === undefined) return found;
  const request = source.openKeyCursor(
    IDBKeyRange.bound([...prefix, first], [...prefix, `${last}\0`], false, true),
  );
  let i = 0;
  let cursor = await read(request);
  while (cursor) {
    const lane = (cursor.key as IDBValidKey[])[prefix.length] as string;
    let next = lanes[i];
    while (next !== undefined && next < lane) next = lanes[++i];
    if (next === undefined) break;
    if (next === lane) {
      found.set(lane, address(cursor));
      if (++i === lanes.length) break;
      cursor.continue();
    } else cursor.continue([...prefix, next]);
    cursor = await read(request);
  }
  return found;
}

function charge(e: Envelope) {
  return Math.max(e.bytes, e.reserved);
}

// A confirmation is immutable until forgotten. Poll its primary key, then
// load only new receipts. Keep no payload for actions outside this projection.
export interface Projection {
  after: bigint;
  keys: ReadonlySet<string>;
  revisions: Map<string, bigint>;
  confirmed: Map<string, StoredAction | undefined>;
}

async function readConfirmations(
  tx: IDBTransaction,
  scope: string,
  batchSize: number,
  projection: Projection,
) {
  const records = tx.objectStore(RECORDS);
  const ids = (await read(
    records.index("status").getAllKeys(range([scope, "confirmed"]), actionLimits.entries + 1),
  )) as [string, string][];
  if (ids.length > actionLimits.entries) throw new Error("Invalid action journal accounting");
  const found = new Map<string, StoredAction | undefined>();
  const missing: [string, string][] = [];
  for (const key of ids) {
    const id = key[1];
    // Resubscribing on each route update should not deserialize the entire
    // journal each time. Reuse just the immutable revision across observers.
    const revision = projection.revisions.get(id);
    if (revision !== undefined && revision <= projection.after) found.set(id, undefined);
    else if (projection.confirmed.has(id)) found.set(id, projection.confirmed.get(id));
    else missing.push(key);
  }
  for (let i = 0; i < missing.length; i += batchSize) {
    const entries: Envelope[] = await Promise.all(
      missing.slice(i, i + batchSize).map((key) => read(records.get(key))),
    );
    for (const entry of entries) {
      const row = unpack(entry);
      const revision = row.proofToken
        ? BigInt(row.proofToken.revision)
        : row.receipt?.metadata?.revision;
      if (revision != null) projection.revisions.set(entry.id, revision);
      const applies =
        row.status === "confirmed" &&
        row.orderKey &&
        projection.keys.has(row.orderKey) &&
        revision != null &&
        revision > projection.after;
      found.set(entry.id, applies ? row : undefined);
    }
  }
  for (const id of projection.revisions.keys()) {
    if (!found.has(id)) projection.revisions.delete(id);
  }
  projection.confirmed = found;
}

export class ActionJournalFull extends Error {
  constructor() {
    super("Action journal limit reached");
  }
}

function checkLimit(m: Scope) {
  if (!uint(m.count) || !uint(m.bytes)) throw new Error("Invalid action journal accounting");
  if (m.count > actionLimits.entries || m.bytes > actionLimits.bytes) throw new ActionJournalFull();
}

function canonicalArgs(wire: string) {
  // Compare across runtimes, including older browsers reopening raw numeric
  // tokens written by a newer browser. Tag strings (including keys) and encode
  // numbers as text before parsing, so even 2^53 and 2^53+1 stay distinct.
  const tagged = wire.replace(/"(?:[^"\\]|\\.)*"|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/g, (token) =>
    token[0] === '"' ? `"s${token.slice(1)}` : `"n${token}"`,
  );
  return JSON.stringify(parseSortedJson(tagged));
}

function sameContent(a: ActionInput, b: ActionInput, compareObjects = false) {
  // The gesture ID (and therefore its digest) can differ for repeated enqueue
  // with an application-supplied idempotency key.
  return (
    a.scope === b.scope &&
    a.alias === b.alias &&
    a.contract === b.contract &&
    (a.argsJson === b.argsJson ||
      (compareObjects && canonicalArgs(a.argsJson) === canonicalArgs(b.argsJson))) &&
    a.orderKey === b.orderKey &&
    a.expectedIncarnation === b.expectedIncarnation &&
    a.precondition === b.precondition &&
    a.expectedEntityVersion === b.expectedEntityVersion
  );
}

function size(limit: number, maximum: number = actionLimits.page) {
  if (!uint(limit) || !limit || limit > maximum) throw new RangeError("Invalid action page size");
  return limit;
}

export const actionStore = {
  async enqueue(
    input: ActionInput,
    current: Guard = allowed,
    probe?: ScopeProbe,
  ): Promise<StoredAction> {
    if (!validInput(input)) throw new TypeError("Invalid action intent");
    return transaction("readwrite", async (tx) => {
      const records = tx.objectStore(RECORDS);
      const m = await meta(tx, input.scope);
      if (probe && m.generation !== probe.generation) throw new Error("Action journal was purged");
      const bindings = tx.objectStore(BINDINGS);
      if (input.intentId !== undefined) {
        const [previous, owners] = await Promise.all([
          read(records.index("intent").get([input.scope, input.intentId])),
          read(bindings.getAllKeys(range([input.scope, "intent", input.intentId]), 2)),
        ]);
        if (previous || owners.length) {
          if (!previous || owners.length !== 1 || (owners[0] as IDBValidKey[])[3] !== previous.id)
            throw new Error("Action intent ID conflict");
          const existing = unpack(previous);
          guard(current);
          if (!existing.version || !sameContent(existing, input, true))
            throw new Error("Action intent ID conflict");
          return existing;
        }
      }
      // The watch can already be on a new deployment while the last
      // successful retry probe is still from the previous deployment.
      const cached = probe?.identity ?? m.identity;
      const source =
        cached &&
        input.expectedIncarnation !== undefined &&
        BigInt(input.expectedIncarnation) !== BigInt(`0x${cached.incarnation}`)
          ? undefined
          : cached;
      const r: StoredAction = {
        ...input,
        version: 1,
        generation: 1,
        birth: crypto.randomUUID(),
        sequence: m.last + 1,
        ...(source === undefined ? {} : { source }),
        attempts: 0,
        status: "queued",
        certainty: "never-sent",
        reason: source ? "recorded" : "awaiting-retry-identity",
      };
      if (!uint(r.sequence)) throw new Error("Action sequence exhausted");
      const head = !r.orderKey || !(await laneHead(tx, r.scope, r.orderKey));
      const e = pack(r, head);
      m.count++;
      m.bytes += charge(e);
      m.last = r.sequence;
      checkLimit(m);
      guard(current);
      records.add(e);
      addBindings(bindings, r);
      saveScope(tx, r.scope, m);
      return r;
    });
  },

  get(scope: string, id: string): Promise<StoredAction | undefined> {
    return transaction("readonly", async (tx) => {
      const e = await read(tx.objectStore(RECORDS).get([scope, id]));
      return e ? unpack(e) : undefined;
    });
  },

  page(
    scope: string,
    { after = 0, limit = actionLimits.defaultPageSize }: ActionPageOptions = {},
  ): Promise<{ items: StoredAction[]; next?: number }> {
    if (!uint(after)) throw new RangeError("Invalid action page cursor");
    return transaction("readonly", async (tx) => {
      const records = tx.objectStore(RECORDS);
      // Either copy of the page address can survive a storage fault. Read the
      // same bounded window from both and resolve it in this single snapshot.
      const count = size(limit, actionLimits.entries) + 1;
      const [bindings, indexed] = await Promise.all([
        read(
          tx
            .objectStore(BINDINGS)
            .getAllKeys(
              IDBKeyRange.bound([scope, "page", after, []], [scope, "page", []], true, true),
              count,
            ),
        ) as Promise<[string, string, number, string][]>,
        read(
          records
            .index("page")
            .getAll(IDBKeyRange.bound([scope, after], [scope, []], true, true), count),
        ) as Promise<Envelope[]>,
      ]);
      const addresses = new Map(bindings.map(([, , seq, id]) => [seq, id]));
      const envelopes = new Map<string, Envelope>();
      for (const e of indexed) {
        envelopes.set(e.id, e);
        // A broken envelope cannot give its command a second page position.
        if (addresses.get(e.sequence) !== e.id && unpack(e).version)
          addresses.set(e.sequence, e.id);
      }
      const ordered = [...addresses].sort(([a], [b]) => a - b);
      const selected = ordered.slice(0, limit);
      const items = await Promise.all(
        selected.map(async ([sequence, id]) => {
          const e: Envelope | undefined =
            envelopes.get(id) ?? (await read(records.get([scope, id])));
          return e && e.sequence === sequence ? unpack(e) : unreadable(scope, id, sequence);
        }),
      );
      const last = selected.at(-1);
      return ordered.length > limit && last ? { items, next: last[0] } : { items };
    });
  },

  heads(
    scope: string,
    keys: readonly string[],
    batchSize: number = actionLimits.page,
    projection?: Projection,
  ): Promise<(StoredAction | undefined)[]> {
    // All parcels in one preview must reflect the same journal snapshot.
    return transaction("readonly", async (tx) => {
      // A receipt and its released lane must be observed in the same transaction.
      if (projection) await readConfirmations(tx, scope, batchSize, projection);
      const records = tx.objectStore(RECORDS);
      const lanes = [...new Set(keys)].sort();
      // Check both copies independently so a missing index entry still holds its lane.
      const [bindings, indexed] = await Promise.all([
        laneAddresses(tx.objectStore(BINDINGS), [scope, "lane"], lanes, (cursor) => {
          const [, , , sequence, id] = cursor.key as [string, string, string, number, string];
          return { id, sequence };
        }),
        laneAddresses(records.index("lane"), [scope], lanes, indexedAddress),
      ]);
      if (!bindings.size && !indexed.size) return [];
      const rows = new Map<string, StoredAction>();
      const pending: [string, string][] = [];
      for (const lane of new Set([...bindings.keys(), ...indexed.keys()])) {
        const head = matchHead(bindings.get(lane), indexed.get(lane));
        if (!head) continue;
        if (head.consistent) pending.push([lane, head.id]);
        else rows.set(lane, unreadable(scope, head.id, head.sequence));
      }
      for (let i = 0; i < pending.length; i += batchSize) {
        await Promise.all(
          pending.slice(i, i + batchSize).map(async ([lane, id]) => {
            rows.set(lane, unpack(await read(records.get([scope, id]))));
          }),
        );
      }
      return keys.map((key) => rows.get(key));
    });
  },

  due(scope: string, contract: string, now: number, limit: number): Promise<StoredAction[]> {
    return transaction("readwrite", async (tx) => {
      const records = tx.objectStore(RECORDS);
      const rows: Envelope[] = await read(
        records
          .index("due")
          .getAll(IDBKeyRange.bound([scope, contract], [scope, contract, now, []]), size(limit)),
      );
      const ready: StoredAction[] = [];
      for (const e of rows) {
        const r = unpack(e);
        if (r.version && e.due === dueAt(r)) ready.push(r);
        else {
          // Quarantine an unreadable head without altering its contents or
          // releasing its lane. Independent sequences remain reachable.
          delete e.due;
          // Removing the bad index field alone could make a damaged lane head
          // look like a healthy unscheduled follower on subsequent reads.
          e.quarantined = true;
          records.put(e);
        }
      }
      return ready;
    });
  },

  /** A stale generation cannot commit, including after explicit erase/recreation. */
  update(
    snapshot: StoredAction,
    edit: (r: StoredAction) => StoredAction | undefined,
    current: Guard = allowed,
    gate?: ActionGate,
  ): Promise<StoredAction | undefined> {
    if (gate !== undefined && !validGate(gate)) throw new Error("Invalid action queue gate");
    return transaction("readwrite", async (tx) => {
      const records = tx.objectStore(RECORDS);
      const e: Envelope | undefined = await read(records.get([snapshot.scope, snapshot.id]));
      if (!e) return undefined;
      const r = unpack(e);
      if (
        !r.version ||
        r.birth !== snapshot.birth ||
        r.generation !== snapshot.generation ||
        terminal(r)
      )
        return undefined;
      const proposed = edit(structuredClone(r));
      if (!proposed) return undefined;
      const next = { ...proposed, generation: r.generation + 1 };
      if (next.status === "retired" && (r.status !== "blocked" || r.certainty !== "not-executed"))
        throw new Error("Cannot retire an undecided action");
      if (next.status === "sending") {
        next.uncertainBeforeSend = r.certainty === "unknown";
        if (r.certainty === "never-sent") next.neverSentBeforeSend = true;
        else delete next.neverSentBeforeSend;
        if (e.due === undefined || e.due > Date.now()) return undefined;
      } else {
        const earlierUnknown =
          r.status === "sending" ? r.uncertainBeforeSend : r.certainty === "unknown";
        if (earlierUnknown && next.certainty !== "decided" && next.certainty !== "unknown")
          throw new Error("Cannot erase an earlier uncertain dispatch");
        if (
          next.certainty === "never-sent" &&
          r.certainty !== "never-sent" &&
          !(r.status === "sending" && r.neverSentBeforeSend === true)
        )
          throw new Error("Cannot erase an earlier dispatch");
        delete next.uncertainBeforeSend;
        delete next.neverSentBeforeSend;
      }
      if (
        !valid(next) ||
        !sameContent(r, next) ||
        next.id !== r.id ||
        next.intentId !== r.intentId ||
        next.digest !== r.digest ||
        next.sequence !== r.sequence ||
        next.birth !== r.birth ||
        (r.key !== undefined && r.key !== next.key)
      )
        throw new Error("Invalid transition of durable action");
      const first = r.orderKey ? await laneHead(tx, r.scope, r.orderKey) : undefined;
      const head = !r.orderKey || (first?.consistent === true && first.id === r.id);
      if (next.status === "sending" && !head) {
        // A disagreement cannot consume the first due page forever. An ordered
        // follower can be promoted later; an inconsistent head needs inspection.
        guard(current);
        delete e.due;
        if (!first?.consistent) e.quarantined = true;
        records.put(seal(e));
        return undefined;
      }
      const replacement = pack(next, head, e.reserved);
      const m = await meta(tx, r.scope);
      // Count active leases under the write lock across tabs. Expiry frees a slot
      // without resolving the outstanding action.
      const now = Date.now();
      const leases = (m.dispatches ?? []).filter(
        (l) =>
          l.until > now && !(l.id === r.id && l.birth === r.birth && l.generation === r.generation),
      );
      if (next.status === "sending" && next.nextAt !== undefined) {
        // A peer may have received Retry-After after this worker read its batch.
        if ((m.gate && m.gate.nextAt > now) || leases.length >= actionLimits.dispatches)
          return undefined;
        leases.push({
          id: next.id,
          birth: next.birth,
          generation: next.generation,
          until: next.nextAt,
        });
      }
      if (leases.length) m.dispatches = leases;
      else delete m.dispatches;
      if (!m.count || m.bytes < charge(e)) throw new Error("Invalid action journal accounting");
      m.bytes += charge(replacement) - charge(e);
      // The next claimant sees any server hold in the same commit that frees the slot.
      if (gate !== undefined) m.gate = mergeGate(m.gate, gate, now);
      checkLimit(m);
      guard(current);
      records.put(replacement);
      saveScope(tx, r.scope, m);
      if (r.orderKey && terminal(next)) {
        const bindings = tx.objectStore(BINDINGS);
        const address = [r.scope, "lane", r.orderKey, r.sequence, r.id];
        if (!head && !(await read(bindings.getKey(address))))
          throw new Error("Invalid action lane binding");
        guard(current);
        bindings.delete(address);
        const successor = head ? await laneHead(tx, r.scope, r.orderKey) : undefined;
        if (successor?.consistent) {
          const envelope: Envelope = await read(records.get([r.scope, successor.id]));
          const action = unpack(envelope);
          const due = dueAt(action);
          guard(current);
          if (action.version && due !== undefined) records.put(seal({ ...envelope, due }));
        }
      }
      return next;
    });
  },

  authPage(
    scope: string,
    limit: number,
    after = 0,
  ): Promise<{ items: StoredAction[]; next?: number }> {
    if (!uint(after)) throw new RangeError("Invalid action page cursor");
    return transaction("readonly", async (tx) => {
      const byStatus = tx.objectStore(RECORDS).index("status");
      const rows: Envelope[] = await read(
        byStatus.getAll(
          IDBKeyRange.bound([scope, "auth", after], [scope, "auth", []], true, true),
          size(limit) + 1,
        ),
      );
      const more = rows.length > limit;
      if (more) rows.pop();
      // Advance over the index records read, including unsupported envelopes.
      // Filtering first can permanently hide unrelated actions behind a damaged row.
      const last = rows.at(-1);
      const items = rows.map(unpack).filter((r) => r.version && r.status === "auth");
      return more && last ? { items, next: last.sequence } : { items };
    });
  },

  nextDue(scope: string, contract: string): Promise<number | undefined> {
    return transaction("readonly", async (tx) => {
      const cursor = await read(
        tx
          .objectStore(RECORDS)
          .index("due")
          .openKeyCursor(range([scope, contract])),
      );
      return cursor ? (cursor.key as [string, string, number, number])[2] : undefined;
    });
  },

  probeScope(scope: string, current: Guard = allowed): Promise<ScopeProbe> {
    return transaction("readwrite", async (tx) => {
      const m = await meta(tx, scope);
      guard(current);
      if (!m.generation) {
        m.generation = crypto.randomUUID();
        saveScope(tx, scope, m);
      }
      return {
        generation: m.generation,
        ...(m.identity && { identity: m.identity }),
        ...(m.gate && { gate: m.gate }),
      };
    });
  },

  gate(scope: string): Promise<ActionGate | undefined> {
    return transaction("readonly", async (tx) => (await meta(tx, scope)).gate);
  },

  setGate(
    scope: string,
    gate: ActionGate | undefined,
    current: Guard = allowed,
    expected?: ActionGate,
    scopeGeneration?: string,
  ): Promise<void> {
    if (gate !== undefined && !validGate(gate)) throw new Error("Invalid action queue gate");
    return transaction("readwrite", async (tx) => {
      const m = await meta(tx, scope);
      guard(current);
      if (scopeGeneration !== undefined && scopeGeneration !== m.generation) return;
      const previous = m.gate;
      if (gate === undefined) {
        // A successful probe or token rotation may clear only the hold it read.
        // Another tab can have received a longer Retry-After while it was waiting.
        if (
          !expected ||
          !previous ||
          previous.reason !== expected.reason ||
          previous.nextAt !== expected.nextAt ||
          previous.failures !== expected.failures ||
          previous.retryAfterUntil !== expected.retryAfterUntil
        )
          return;
        const hard = hardDeadline(previous);
        if (hard > Date.now())
          m.gate = { reason: "retry_after", nextAt: hard, failures: previous.failures };
        else delete m.gate;
      } else m.gate = mergeGate(previous, gate, Date.now());
      saveScope(tx, scope, m);
    });
  },

  remember(
    scope: string,
    identity: RetryIdentity,
    current: Guard = allowed,
    probe?: ScopeProbe,
  ): Promise<boolean> {
    if (!isRetryIdentity(identity) || !usableIdentity(identity))
      throw new Error("Retry identity is uninitialized");
    return transaction("readwrite", async (tx) => {
      const m = await meta(tx, scope);
      guard(current);
      if (probe && m.generation !== probe.generation) return false;
      const previous = m.identity;
      if (retryIdentityRegressed(previous, identity)) return false;
      if (
        previous?.incarnation !== identity.incarnation &&
        probe &&
        previous?.incarnation !== probe.identity?.incarnation
      ) {
        // A conflicting history was learned while this GET was in flight.
        // Another probe observes it before making a fresh decision.
        return false;
      }
      saveScope(tx, scope, { ...m, identity });
      return true;
    });
  },

  forget(scope: string, id: string, current: Guard = allowed): Promise<boolean> {
    return transaction("readwrite", async (tx) => {
      const records = tx.objectStore(RECORDS);
      const e: Envelope | undefined = await read(records.get([scope, id]));
      if (!e) return false;
      const r = unpack(e);
      if (!terminal(r)) return false;
      const m = await meta(tx, scope);
      guard(current);
      if (!m.count || m.bytes < charge(e)) throw new Error("Invalid action journal accounting");
      records.delete([scope, id]);
      const bindings = tx.objectStore(BINDINGS);
      bindings.delete([scope, "page", r.sequence, id]);
      if (r.intentId) bindings.delete([scope, "intent", r.intentId, id]);
      saveScope(tx, scope, { ...m, count: m.count - 1, bytes: m.bytes - charge(e) });
      return true;
    });
  },

  purge(scope: string, current: Guard = allowed): Promise<void> {
    return transaction("readwrite", async (tx) => {
      const scopes = tx.objectStore(META);
      // Wait until we hold the write lock before consulting the active identity.
      await read(scopes.getKey(scope));
      guard(current);
      tx.objectStore(RECORDS).delete(range([scope]));
      tx.objectStore(BINDINGS).delete(range([scope]));
      scopes.delete(scope);
    });
  },
};
