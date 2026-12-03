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
import { decimalCounter } from "./protocol.js";

/** Only data crossing this boundary may be written to the journal. */
interface ActionInput {
  scope: string;
  id: string;
  alias: string;
  contract: string;
  argsJson: string;
  digest: string;
  precondition?: string;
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
}

export interface ActionPageOptions {
  after?: number;
  limit?: number;
}

export const actionLimits = {
  entries: 4096,
  bytes: 32 * 1024 * 1024,
  page: 100,
  dispatches: 4,
} as const;

const DATABASE = "flower.offline-actions";
const SCHEMA_VERSION = 4;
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
  reserved?: number;
  header?: string;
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
      if (abandoned) {
        req.transaction?.abort();
        return;
      }
      // The connection timeout bounds lock acquisition. Migration ends at commit or abort.
      clearTimeout(timer);
      // Version 4 fences workers which do not understand guarded commands.
      // Version 3 already has the bindings, indices and exact immutable envelopes.
      if (oldVersion === 3) return;
      const db = req.result;
      const bindings = db.createObjectStore(BINDINGS);
      if (oldVersion !== 0) {
        const records = req.transaction?.objectStore(RECORDS);
        if (!records) throw new Error("Missing journal upgrade transaction");
        migrateBindings(records, bindings);
        return;
      }
      const records = db.createObjectStore(RECORDS, { keyPath: ["scope", "id"] });
      records.createIndex("page", ["scope", "sequence"], { unique: true });
      records.createIndex("intent", ["scope", "intentId"], { unique: true });
      records.createIndex("lane", ["scope", "lane", "sequence"]);
      records.createIndex("status", ["scope", "data.status", "sequence"]);
      records.createIndex("due", ["scope", "due", "sequence"]);
      db.createObjectStore(META);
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

function range(prefix: (string | number)[]) {
  // A string followed by NUL is its least strictly greater string. This scope
  // range also erases legacy records whose malformed primary id is an array.
  const last = prefix.at(-1);
  const upper = typeof last === "string" ? [...prefix.slice(0, -1), `${last}\0`] : [...prefix, []];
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

function pack(r: StoredAction, head: boolean): Envelope {
  const due = dueAt(r);
  return {
    scope: r.scope,
    id: r.id,
    sequence: r.sequence,
    data: r,
    ...fingerprint(r),
    ...(r.intentId === undefined ? {} : { intentId: r.intentId }),
    ...(terminal(r) || !r.orderKey ? {} : { lane: r.orderKey }),
    ...(head && due !== undefined ? { due } : {}),
  };
}

// The optional stamp makes accidental loss of an index field visible on read.
// Rows written before the stamp still carry their checked data and stable keys.
function header(e: Envelope) {
  return JSON.stringify([e.checksum, e.due ?? null, e.reserved ?? null]);
}

function seal(e: Envelope) {
  e.header = header(e);
  return e;
}

// Read unrecognized formats only through their stable address. Do not expose
// unknown payloads, persist a guessed conversion or manufacture a new command.
function unpack(e: Envelope): StoredAction {
  try {
    const r = e.data;
    if (
      r &&
      e.quarantined === undefined &&
      (e.header === undefined || e.header === header(e)) &&
      (e.reserved === undefined || uint(e.reserved)) &&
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
  if (r.orderKey && !terminal(r)) store.put(1, [r.scope, "lane", r.orderKey, r.sequence, r.id]);
}

function migrateBindings(records: IDBObjectStore, bindings: IDBObjectStore) {
  // One cursor materializes at most one legacy payload at a time. Existing
  // commands and receipts are never rewritten, including after a lost reply.
  const scopes = records.transaction.objectStore(META);
  // Primary keys are ordered by scope then id. Only one scope's accumulator
  // is kept while the upgrade reads legacy rows; totals are discarded below.
  let previousScope: string | undefined;
  let count = 0,
    bytes = 0,
    last = 0;
  function flush() {
    if (previousScope !== undefined) bindings.put({ count, bytes, last }, [1, previousScope]);
    count = 0;
    bytes = 0;
    last = 0;
  }
  const scan = records.openCursor();
  scan.onsuccess = () => {
    const cursor = scan.result;
    if (!cursor) {
      flush();
      numberDamagedPages(bindings, scopes);
      return;
    }
    const e: Envelope = cursor.value;
    const scope = (cursor.primaryKey as [unknown, unknown])[0];
    if (name(scope)) {
      if (previousScope !== scope) {
        flush();
        previousScope = scope;
      }
      count++;
      bytes +=
        uint(e.bytes) && (e.reserved === undefined || uint(e.reserved)) ? charge(e) : Number.NaN;
      if (uint(e.sequence)) last = Math.max(last, e.sequence);
    }
    const r = unpack(e);
    if (r.version) addBindings(bindings, r);
    else {
      const [scope, key] = cursor.primaryKey as [unknown, unknown];
      // SDK scopes are always strings. Unaddressable foreign keys stay untouched.
      if (!name(scope)) {
        cursor.continue();
        return;
      }
      const id = name(key) ? key : crypto.randomUUID();
      if (uint(e.sequence) && e.sequence > 0) bindings.put(1, [scope, "page", e.sequence, id]);
      else bindings.put(1, [0, scope, id]);
      if (
        !e.data ||
        typeof e.data !== "object" ||
        (!name(e.intentId) && !name(e.data.intentId) && !name(e.lane) && !name(e.data.orderKey))
      ) {
        // With no remaining assignment evidence, other scopes can still operate.
        // This scope stays inspectable and its explicit purge removes the fence.
        bindings.put(1, [scope, "unresolved-bindings"]);
      }
      // Neither of two divergent claims is safe to reuse. Hold all named
      // candidates; placing a damaged lane member first forbids overtaking it.
      for (const intent of new Set([e.intentId, e.data?.intentId]))
        if (name(intent)) bindings.put(1, [scope, "intent", intent, id]);
      for (const lane of new Set([e.lane, e.data?.orderKey]))
        if (name(lane)) bindings.put(1, [scope, "lane", lane, 0, id]);
    }
    cursor.continue();
  };
}

// Assign a page address after all trustworthy positions have been indexed. The
// temporary numeric-prefix keys are disjoint from every normal (string) scope.
function numberDamagedPages(bindings: IDBObjectStore, scopes: IDBObjectStore) {
  const pending = bindings.openKeyCursor(IDBKeyRange.bound([0], [1], false, true));
  pending.onsuccess = async () => {
    const cursor = pending.result;
    if (!cursor) {
      auditLegacyScopes(bindings, scopes);
      return;
    }
    try {
      const [, scope, id] = cursor.key as [number, string, string];
      const m: Scope | undefined = await read(scopes.get(scope));
      const last = await read(bindings.openKeyCursor(range([scope, "page"]), "prev"));
      const highest = (last?.key as [string, string, number, string] | undefined)?.[2] ?? 0;
      let sequence = Math.max(highest, uint(m?.last) ? m.last : 0) + 1;
      if (!uint(sequence)) {
        sequence = 1;
        while (await read(bindings.getKey(range([scope, "page", sequence])))) sequence++;
      }
      bindings.add(1, [scope, "page", sequence, id]);
      if (m && uint(m.last) && sequence > m.last) scopes.put({ ...m, last: sequence }, scope);
      bindings.delete(cursor.key);
      cursor.continue();
    } catch {
      bindings.transaction.abort();
    }
  };
}

// Verify unstamped scope totals against stored rows before enforcing capacity limits.
function auditLegacyScopes(bindings: IDBObjectStore, scopes: IDBObjectStore) {
  const scan = scopes.openCursor();
  scan.onsuccess = async () => {
    const cursor = scan.result;
    if (!cursor) {
      bindings.delete(IDBKeyRange.bound([1], [2], false, true));
      return;
    }
    const scope = cursor.primaryKey;
    if (!name(scope)) {
      cursor.continue();
      return;
    }
    try {
      const actual = (await read(bindings.get([1, scope]))) ?? { count: 0, bytes: 0, last: 0 };
      const m: Scope = cursor.value;
      if (m && m.count === actual.count && m.bytes === actual.bytes && m.last >= actual.last) {
        try {
          cursor.update({ ...m, integrity: inventory(scope, m) });
        } catch {
          /* Leave malformed legacy data inspectable. */
        }
      }
      cursor.continue();
    } catch {
      scopes.transaction.abort();
    }
  };
}

interface LaneHead {
  id: string;
  sequence: number;
  consistent: boolean;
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
  if (!binding && !indexed) return undefined;
  const indexedId = (indexed?.primaryKey as [string, string] | undefined)?.[1];
  const sequence = (indexed?.key as [string, string, number] | undefined)?.[2];
  return {
    id: binding?.[4] ?? indexedId ?? "",
    sequence: binding?.[3] ?? sequence ?? 0,
    consistent: !!binding && binding[4] === indexedId && binding[3] === sequence,
  };
}

function charge(e: Envelope) {
  return Math.max(e.bytes, e.reserved ?? 0);
}

function checkLimit(m: Scope) {
  if (!uint(m.count) || !uint(m.bytes)) throw new Error("Invalid action journal accounting");
  if (m.count > actionLimits.entries || m.bytes > actionLimits.bytes)
    throw new Error("Action journal limit reached");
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
    a.precondition === b.precondition &&
    a.expectedEntityVersion === b.expectedEntityVersion
  );
}

function size(limit: number) {
  if (!uint(limit) || !limit || limit > actionLimits.page)
    throw new RangeError("Invalid action page size");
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
      if (await read(bindings.getKey([input.scope, "unresolved-bindings"])))
        throw new Error("Unrecoverable action bindings for this scope");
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
      const source = probe?.identity ?? m.identity;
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
      // Another row's large receipt cannot consume the space needed for this
      // gesture's ordinary lifecycle (in particular, cancellation at the cap).
      e.reserved = e.bytes + 1024;
      m.count++;
      m.bytes += charge(e);
      m.last = r.sequence;
      checkLimit(m);
      guard(current);
      records.add(seal(e));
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
    { after = 0, limit = 32 }: ActionPageOptions = {},
  ): Promise<{ items: StoredAction[]; next?: number }> {
    if (!uint(after)) throw new RangeError("Invalid action page cursor");
    return transaction("readonly", async (tx) => {
      const records = tx.objectStore(RECORDS);
      // Either copy of the page address can survive a storage fault. Read the
      // same bounded window from both and resolve it in this single snapshot.
      const count = size(limit) + 1;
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

  head(scope: string, orderKey: string): Promise<StoredAction | undefined> {
    return transaction("readonly", async (tx) => {
      const first = await laneHead(tx, scope, orderKey);
      if (!first) return undefined;
      if (!first.consistent) return unreadable(scope, first.id, first.sequence);
      const e: Envelope = await read(tx.objectStore(RECORDS).get([scope, first.id]));
      return unpack(e);
    });
  },

  due(scope: string, now: number, limit: number): Promise<StoredAction[]> {
    return transaction("readwrite", async (tx) => {
      const records = tx.objectStore(RECORDS);
      const rows: Envelope[] = await read(
        records.index("due").getAll(IDBKeyRange.bound([scope], [scope, now, []]), size(limit)),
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
      if (
        next.status === "sending" &&
        (await read(tx.objectStore(BINDINGS).getKey([r.scope, "unresolved-bindings"])))
      ) {
        guard(current);
        e.quarantined = true;
        delete e.due;
        records.put(seal(e));
        return undefined;
      }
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
      const replacement = pack(next, head);
      if (e.reserved !== undefined) replacement.reserved = e.reserved;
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
      records.put(seal(replacement));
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

  nextDue(scope: string): Promise<number | undefined> {
    return transaction("readonly", async (tx) => {
      const cursor = await read(
        tx
          .objectStore(RECORDS)
          .index("due")
          .openKeyCursor(range([scope])),
      );
      return cursor ? (cursor.key as [string, number, number])[1] : undefined;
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
