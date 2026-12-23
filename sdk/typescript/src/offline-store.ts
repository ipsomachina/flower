import {
  type EraseTarget,
  finishErasures,
  parseErasureFence,
  pendingErasures,
  rememberErasure,
  seenErasureKey,
} from "./offline-erasure.js";
import { decimalCounter } from "./protocol.js";
import type { WatchSnapshot } from "./watch.js";

export interface StoredView<T> {
  readonly snapshot: WatchSnapshot<T>;
  readonly confirmedAt: number;
}

// The adapter decides how to split a payload. Its header and every changed
// part share the lease check and commit of an ordinary offline view.
export interface ViewParts<T> {
  scopeRows: number;
  totalRows: number;
  changed(header: unknown, previous: T): number[] | undefined;
  read(header: unknown, parts: unknown[], previous?: T, changed?: number[]): T | undefined;
  staged(value: T): Promise<StagedPrefix | undefined> | undefined;
  write(
    value: T,
    previous: unknown,
    staged: number,
  ): {
    ordered: boolean;
    header: { count: number };
    replace: boolean;
    parts: Map<number, readonly unknown[]>;
    edits: Map<number, readonly (readonly [string, unknown])[]>;
  };
}

export interface ViewLease {
  readonly scope: string;
  readonly key: string;
  readonly generation: string;
}

export class StaleView extends Error {
  constructor() {
    super("The offline view has been invalidated");
  }
}

const DB_NAME = "flower.offline-views";
const LEASES = "leases";
const GUARDS = "guards";
const UNPUBLISHED_ERASURE = "unpublished";
const LATEST_ERASURE = "latest";
const VIEWS = "views";
const PARTS = "viewParts";
const PROJECTION_SCOPE = "projectionScope";
const STAGING = "staging";
const CONFIRMATIONS = "confirmations";
const MAX_VIEWS = 64;
const MAX_LEASES = 512;
const TIMEOUT_MS = 5_000;

// Use the same source for leases, private prefixes and layout IDs. Like
// ordinary offline views, these must also work when randomUUID is absent.
export function newViewToken() {
  return crypto.getRandomValues(new Uint32Array(4)).join("-");
}

let connection: Promise<IDBDatabase> | undefined;

// A pending caller captures its last observed durable fence before it waits
// for a lock. A new caller may acknowledge a previously unseen erase and
// reopen. Callers already waiting retain their original fence.
let localAcknowledgment: { fence: string | undefined } | undefined;
export function readErasureFence(): string | undefined {
  if (localAcknowledgment) return localAcknowledgment.fence;
  try {
    return globalThis.window?.localStorage?.getItem(seenErasureKey) ?? undefined;
  } catch {
    return undefined;
  }
}

function acknowledgeErasure(fence: string | undefined) {
  try {
    if (fence === undefined) window.localStorage.removeItem(seenErasureKey);
    else window.localStorage.setItem(seenErasureKey, fence);
    localAcknowledgment = undefined;
  } catch {
    // When storage is restricted, a fresh watch in this document can still reopen.
    localAcknowledgment = { fence };
  }
}

function open(): Promise<IDBDatabase> {
  if (connection) return connection;
  const opening = new Promise<IDBDatabase>((resolve, reject) => {
    const request = indexedDB.open(DB_NAME, 2);
    let abandoned = false;
    function fail(error: unknown) {
      abandoned = true;
      clearTimeout(timer);
      reject(error);
    }
    const timer = setTimeout(
      () => fail(new Error("Opening offline storage timed out")),
      TIMEOUT_MS,
    );
    request.onerror = () => fail(request.error);
    request.onblocked = () => fail(new Error("Opening offline storage is blocked"));
    request.onupgradeneeded = ({ oldVersion }) => {
      if (abandoned) {
        request.transaction?.abort();
        return;
      }
      const db = request.result;
      const upgrade = request.transaction;
      if (!upgrade) throw new Error("Missing upgrade transaction");
      // An earlier preview used incompatible mount addresses and no guard store.
      if (oldVersion === 1 && !db.objectStoreNames.contains(GUARDS)) {
        upgrade.abort();
        return;
      }
      if (!oldVersion) db.createObjectStore(GUARDS);
      const leases = oldVersion ? upgrade.objectStore(LEASES) : db.createObjectStore(LEASES);
      const views = oldVersion ? upgrade.objectStore(VIEWS) : db.createObjectStore(VIEWS);
      if (!oldVersion) views.createIndex(CONFIRMATIONS, "confirmedAt");
      leases.createIndex(STAGING, "staging.started");
      views.createIndex(PROJECTION_SCOPE, PROJECTION_SCOPE);
      db.createObjectStore(PARTS);
    };
    request.onsuccess = () => {
      clearTimeout(timer);
      const db = request.result;
      if (abandoned) {
        db.close();
        return;
      }
      // A terminated tab cannot run abort handlers. Sweep its abandoned
      // prefixes after reopening, even when only other views are used.
      const sweep = setTimeout(() => {
        void transaction([LEASES], "readonly", (tx) =>
          result(tx.objectStore(LEASES).index(STAGING).count()),
        )
          .then((count) =>
            count ? transaction([LEASES, VIEWS], "readwrite", roomForPrefix) : false,
          )
          .catch(() => {});
      }, prefixLifetime);
      function disconnect() {
        clearTimeout(sweep);
        db.close();
        if (connection === opening) connection = undefined;
      }
      db.onversionchange = disconnect;
      db.onclose = disconnect;
      resolve(db);
    };
  });
  connection = opening;
  void opening.catch(() => {
    if (connection === opening) connection = undefined;
  });
  return opening;
}

function result<T>(request: IDBRequest<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });
}

// Work may await only IndexedDB requests inside this transaction. A successful
// request can still be rolled back, e.g. if the browser reports a quota failure.
async function transaction<T>(
  stores: string[],
  mode: IDBTransactionMode,
  work: (tx: IDBTransaction) => Promise<T>,
): Promise<T> {
  const db = await open();
  // Every transaction can check durable erasure guards.
  const tx = db.transaction([...stores, GUARDS, ...(stores.includes(VIEWS) ? [PARTS] : [])], mode);
  let timer: ReturnType<typeof setTimeout> | undefined;
  const done = new Promise<void>((resolve, reject) => {
    tx.oncomplete = () => resolve();
    tx.onabort = () => reject(tx.error ?? new Error("Offline storage transaction aborted"));
    timer = setTimeout(() => {
      try {
        tx.abort();
      } catch {
        // A commit can win the timer race before its completion event runs.
        // Only the ensuing complete/abort event can tell us its outcome.
        return;
      }
      reject(new Error("Offline storage transaction timed out"));
    }, TIMEOUT_MS);
  });
  try {
    const [value] = await Promise.all([work(tx), done]);
    return value;
  } catch (error) {
    try {
      tx.abort();
    } catch {
      // Already aborted or completed.
    }
    throw error;
  } finally {
    clearTimeout(timer);
  }
}

type Address = Pick<ViewLease, "scope" | "key">;

function address({ scope, key }: Address) {
  return [scope, key];
}

interface LeaseRecord {
  generation: string;
  staging?: { id: string; started: number };
  // Leases created before the first erasure start at zero.
  born?: { latest: bigint; unpublished: bigint };
  // A denied view with an unreadable journal keeps only a witness for an
  // already-queued, conditional scope erase. It cannot authorize reads/writes.
  retired?: true;
  // null records an established history-less stream; only identified
  // histories give their revisions a common ordering.
  history?: WatchSnapshot<unknown>["history"];
  revision?: bigint;
}

async function leaseRecord(tx: IDBTransaction, view: Address): Promise<LeaseRecord | undefined> {
  const record: LeaseRecord | undefined = await result(tx.objectStore(LEASES).get(address(view)));
  return typeof record?.generation === "string" && record.generation.length ? record : undefined;
}

async function targetsCurrent(tx: IDBTransaction, target: EraseTarget) {
  if (!target.guard) return true;
  const record = await leaseRecord(tx, { scope: target.scope, key: target.guard.key });
  return record?.generation === target.guard.generation;
}

// A scope can contain views from different admission epochs. A refusal
// learned without a lease covers only generations that already existed.
interface Erasures {
  latest: string | undefined;
  unpublished: string | undefined;
}
type Coverage = "all" | { clock: keyof Erasures; order: bigint } | undefined;

function coverage(target: EraseTarget, current: Erasures): Coverage {
  const clock = target.order === undefined ? "unpublished" : "latest";
  const cutoff = target.order === undefined ? target.fence : target.order;
  if (cutoff === undefined || cutoff === (current[clock] ?? null)) return "all";
  if (cutoff === null) return { clock, order: 0n };
  const now = current[clock];
  if (now === undefined) return undefined;
  const observed = parseErasureFence(cutoff);
  const latest = parseErasureFence(now);
  return observed.database === latest.database && observed.order <= latest.order
    ? { clock, order: observed.order }
    : undefined;
}

function coversGeneration(through: Coverage, record: LeaseRecord | undefined) {
  if (through === undefined || through === "all") return through === "all";
  const born = record?.born?.[through.clock];
  return typeof born !== "bigint" || born <= through.order;
}

async function journalAllows(
  tx: IDBTransaction,
  lease: ViewLease,
  record: LeaseRecord,
  effect?: () => void,
) {
  let pending = pendingErasures(lease.scope, lease.key);
  while (pending.length) {
    for (const target of pending) {
      const through =
        target.fence === undefined && target.order === undefined
          ? "all"
          : coverage(target, await erasures(tx));
      if (coversGeneration(through, record) && (await targetsCurrent(tx, target))) return false;
    }
    // A tab unable to open IndexedDB can queue a logout while we await a
    // stale guard. Keep checking until every remaining intent was examined.
    const current = pendingErasures(lease.scope, lease.key);
    if (current.every((item) => pending.some((seen) => seen.id === item.id))) break;
    pending = current;
  }
  effect?.();
  return true;
}

async function checkedRecord(tx: IDBTransaction, lease: ViewLease, effect?: () => void) {
  const record = await leaseRecord(tx, lease);
  if (!record || record.retired || record.generation !== lease.generation) return undefined;
  return (await journalAllows(tx, lease, record, effect)) ? record : undefined;
}

async function matches(tx: IDBTransaction, lease: ViewLease) {
  return (await checkedRecord(tx, lease)) !== undefined;
}

async function requireCurrent(tx: IDBTransaction, lease: ViewLease) {
  const record = await checkedRecord(tx, lease);
  if (!record) throw new StaleView();
  return record;
}

function scopeRange(scope: string) {
  return IDBKeyRange.bound([scope], [scope, []], false, true);
}

function partRange(id: IDBValidKey | IDBKeyRange) {
  if (id instanceof IDBKeyRange) return id; // whole scope
  if (!Array.isArray(id)) throw new Error("Invalid view address");
  return IDBKeyRange.bound(id, [...id, []], false, true);
}

function discardView(tx: IDBTransaction, id: IDBValidKey | IDBKeyRange) {
  tx.objectStore(VIEWS).delete(id);
  tx.objectStore(PARTS).delete(partRange(id));
}

function erase(tx: IDBTransaction, { scope, key }: EraseTarget, selected?: IDBValidKey[]) {
  // All string view keys sort below the empty array at the upper bound.
  const range = key === undefined ? scopeRange(scope) : [scope, key];
  for (const address of selected ?? [range]) {
    tx.objectStore(LEASES).delete(address);
    discardView(tx, address);
  }
}

// undefined skips the erase. "all" retains the fast indexed range deletion.
// Only a delayed unleased refusal needs to inspect compact lease metadata.
type Selection = "all" | IDBValidKey[] | undefined;
async function select(
  tx: IDBTransaction,
  target: EraseTarget,
  current: Erasures,
): Promise<Selection> {
  const through = coverage(target, current);
  if (through === undefined || through === "all") return through;
  const range = target.key === undefined ? scopeRange(target.scope) : [target.scope, target.key];
  const leases = tx.objectStore(LEASES);
  const [keys, records, views] = await Promise.all([
    result(leases.getAllKeys(range)),
    result(leases.getAll(range)),
    result(tx.objectStore(VIEWS).getAllKeys(range)),
  ]);
  const selected = keys.filter((_, i) => coversGeneration(through, records[i]));
  // A payload without a generation cannot belong to a newer authorized view.
  selected.push(...views.filter((view) => !keys.some((key) => indexedDB.cmp(view, key) === 0)));
  return selected.length ? selected : undefined;
}

async function replay(tx: IDBTransaction, pending: EraseTarget[], current: Erasures) {
  // Evaluate every guard before deleting any issuing generations.
  const selections = await Promise.all(
    pending.map(async (target) =>
      (await targetsCurrent(tx, target)) ? select(tx, target, current) : undefined,
    ),
  );
  if (selections.some((selection) => selection !== undefined)) advanceErasure(tx, current);
  pending.forEach((target, i) => {
    const chosen = selections[i];
    if (chosen !== undefined) erase(tx, target, chosen === "all" ? undefined : chosen);
  });
}

function durableFence(tx: IDBTransaction): Promise<string | undefined> {
  return result(tx.objectStore(GUARDS).get(UNPUBLISHED_ERASURE));
}

function latestErasure(tx: IDBTransaction): Promise<string | undefined> {
  return result(tx.objectStore(GUARDS).get(LATEST_ERASURE));
}

async function erasures(tx: IDBTransaction): Promise<Erasures> {
  const [unpublished, latest] = await Promise.all([durableFence(tx), latestErasure(tx)]);
  return { unpublished, latest };
}

function advanceErasure(tx: IDBTransaction, current: Erasures) {
  const previous = current.latest === undefined ? undefined : parseErasureFence(current.latest);
  const database = previous?.database ?? newViewToken();
  current.latest = `${database}:${(previous?.order ?? 0n) + 1n}`;
  tx.objectStore(GUARDS).put(current.latest, LATEST_ERASURE);
  return current.latest;
}

export interface Admission {
  fence: string | undefined;
  order?: string | null;
  observeOrder?: (order: string | null) => void;
}

type BeforeErase = (
  inTransaction: boolean,
  recordUnpublished?: () => string,
  latest?: string,
) => void;

async function invalidate(
  target: EraseTarget,
  stillCurrent = () => true,
  beforeErase?: BeforeErase,
  replacement?: SnapshotOrder,
): Promise<boolean> {
  let unpublished: string | undefined;
  function notify(tx?: IDBTransaction, latest?: string) {
    beforeErase?.(
      !!tx,
      tx && latest
        ? () => {
            tx.objectStore(GUARDS).put(latest, UNPUBLISHED_ERASURE);
            if (replacement) unpublished = latest;
            return latest;
          }
        : undefined,
      latest,
    );
    beforeErase = undefined;
  }

  const operation = transaction([LEASES, VIEWS], "readwrite", async (tx) => {
    // Wait until this transaction actually holds the lock before checking
    // an unleased caller's session (another tab may have invalidated it).
    const current = await erasures(tx);
    const issuer = await leaseRecord(tx, {
      scope: target.scope,
      key: target.guard?.key ?? target.key ?? "",
    });
    if (replacement) {
      // A late memory refresh must not retire a newer cut. Check the
      // generation, its revision and the login while holding the write lock.
      if (
        !stillCurrent() ||
        target.fence !== (current.unpublished ?? null) ||
        (target.order !== undefined && target.order !== (current.latest ?? null)) ||
        issuer?.retired ||
        (issuer && superseded({ ...replacement, reset: false }, issuer))
      )
        throw new StaleView();
      if (!issuer) return { removed: false, pending: [] };
    }
    const valid =
      !target.guard || (!issuer?.retired && issuer?.generation === target.guard.generation);
    let pending: ReturnType<typeof pendingErasures> = [];
    let journalUnreadable = false;
    try {
      pending = pendingErasures(target.scope, target.key);
    } catch {
      journalUnreadable = true;
    }
    if (replacement && (journalUnreadable || pending.length)) throw new StaleView();
    if (pending.length) await replay(tx, pending, current);
    const chosen = valid ? await select(tx, target, current) : undefined;
    const removed = chosen !== undefined && stillCurrent();
    if (replacement && !removed) throw new StaleView();
    if (removed) {
      notify(tx, advanceErasure(tx, current));
      erase(tx, target, chosen === "all" ? undefined : chosen);
      if (journalUnreadable && target.key !== undefined && issuer) {
        // The payload is gone. Preserve only the proof needed to replay a wider
        // outstanding erasure once Web Storage is accessible again.
        tx.objectStore(LEASES).put(
          {
            generation: issuer.generation,
            ...(issuer.born === undefined ? {} : { born: issuer.born }),
            retired: true,
          },
          [target.scope, target.key],
        );
      }
    }
    return { removed, pending };
  });
  const outcome = await operation.catch(async (error: unknown) => {
    // A replacement is conditional on the disk revision above. A deferred
    // erasure could outlive that check and destroy a successor instead.
    if (replacement) throw error;
    if (!stillCurrent()) return { removed: false, pending: [] };
    try {
      notify();
      await rememberErasure(target, stillCurrent);
    } catch (journalError) {
      throw new AggregateError(
        [error, journalError],
        "Offline erasure failed and could not be queued. Retry invalidation.",
      );
    }
    throw error; // The caller can only report completion after a physical erase.
  });
  if (unpublished) acknowledgeErasure(unpublished);
  if (outcome.pending.length) await finishErasures(outcome.pending);
  return outcome.removed;
}

function u64(value: unknown): value is bigint {
  return typeof value === "bigint" && value >= 0n && value <= 0xffff_ffff_ffff_ffffn;
}

function storedView<T>(record: StoredView<T> | undefined): StoredView<T> | undefined {
  if (!record) return undefined;
  const { snapshot, confirmedAt } = record;
  if (
    !Number.isSafeInteger(confirmedAt) ||
    confirmedAt < 0 ||
    confirmedAt > 8_640_000_000_000_000 ||
    !snapshot ||
    typeof snapshot !== "object" ||
    !Object.hasOwn(snapshot, "value")
  )
    return undefined;
  const { value, revision, id, reset, history } = snapshot;
  if (!u64(revision) || (id !== undefined && !u64(id)) || typeof reset !== "boolean")
    return undefined;
  if (history != null) {
    if (typeof history.group !== "string" || !history.group) return undefined;
    try {
      if (decimalCounter(history.incarnation) === "0") return undefined;
    } catch {
      return undefined;
    }
  }
  // Expose only the wire fields understood by this SDK, even for an entry
  // written by another version of the application in the same browser origin.
  return {
    confirmedAt,
    snapshot: {
      value,
      revision,
      reset,
      ...(id === undefined ? {} : { id }),
      ...(history === undefined
        ? {}
        : { history: history && { group: history.group, incarnation: history.incarnation } }),
    },
  };
}

async function evictionKey(views: IDBObjectStore, savedKey: string[], count: number) {
  const ordered = views.index(CONFIRMATIONS);
  if ((await result(ordered.count())) < count) {
    // An incompatible row with no indexable timestamp is not an eviction
    // candidate in the date index. Find it by primary key without loading values.
    const [all, dated] = await Promise.all([
      result(views.getAllKeys()),
      result(ordered.getAllKeys()),
    ]);
    return all.find(
      (key) =>
        indexedDB.cmp(key, savedKey) !== 0 &&
        !dated.some((other) => indexedDB.cmp(key, other) === 0),
    );
  }
  const [first, second] = await result(ordered.getAllKeys(undefined, 2));
  // A clock adjustment or a timestamp tie can make this very write the
  // oldest. Always keep it and evict the oldest other confirmed view.
  return first !== undefined && indexedDB.cmp(first, savedKey) === 0 ? second : first;
}

type SnapshotOrder = Pick<WatchSnapshot<unknown>, "history" | "revision" | "reset">;
type ViewOrder = Pick<LeaseRecord, "history" | "revision">;

function sameHistory(a: SnapshotOrder["history"], b: SnapshotOrder["history"]) {
  return a?.group === b?.group && a?.incarnation === b?.incarnation;
}

export function newerInHistory(next: ViewOrder, previous: ViewOrder) {
  return (
    !!next.history &&
    sameHistory(next.history, previous.history) &&
    next.revision !== undefined &&
    previous.revision !== undefined &&
    next.revision > previous.revision
  );
}

// Only a reset may switch subscriptions, including to/from a server without
// history metadata. Two unidentified revisions are incomparable.
export function superseded(
  snapshot: SnapshotOrder,
  previous: ViewOrder,
  resetBaseline = false,
): boolean {
  if (previous.history === undefined) return false;
  if (!sameHistory(snapshot.history, previous.history)) return !snapshot.reset && !resetBaseline;
  return (
    !!snapshot.history && previous.revision !== undefined && snapshot.revision < previous.revision
  );
}

// A private prefix has no view header, so even a cache-only reader cannot
// see it. Erasing its view or scope also erases every part in that prefix.
export interface StagedPrefix {
  id: string;
  blocks: number;
}

function dropPrefix(tx: IDBTransaction, key: IDBValidKey, owner: LeaseRecord) {
  tx.objectStore(PARTS).delete(partRange(key));
  delete owner.staging;
  tx.objectStore(LEASES).put(owner, key);
}

const prefixLifetime = 60_000;

// Reap prefixes abandoned by a terminated document. The next opener of the
// same view always reclaims its prefix immediately. A slow writer can still
// publish by doing one ordinary full save instead.
async function roomForPrefix(tx: IDBTransaction) {
  const leases = tx.objectStore(LEASES).index(STAGING);
  const owners: LeaseRecord[] = await result(leases.getAll());
  let pending = 0;
  let keys: IDBValidKey[] | undefined;
  for (const [i, owner] of owners.entries()) {
    if (!owner?.staging) continue;
    if (Math.abs(Date.now() - owner.staging.started) < prefixLifetime) pending++;
    else {
      keys ??= await result(leases.getAllKeys());
      const key = keys[i];
      if (key && !(await result(tx.objectStore(VIEWS).getKey(key)))) dropPrefix(tx, key, owner);
    }
  }
  return pending < 4;
}

function discardPrefix(lease: ViewLease, id: string) {
  return transaction([LEASES, VIEWS], "readwrite", async (tx) => {
    const owner = await leaseRecord(tx, lease);
    if (owner?.generation === lease.generation && owner.staging?.id === id)
      dropPrefix(tx, address(lease), owner);
  }).catch(() => {}); // The next claim also cleans up interrupted writes.
}

export function stageBootstrap(lease: ViewLease, signal: AbortSignal) {
  const key = address(lease);
  const id = newViewToken();
  let active = true;
  let blocks = 0;
  let pending = Promise.resolve();
  let queued = 0;
  let timer: ReturnType<typeof setTimeout> | undefined;
  function discard() {
    clearTimeout(timer);
    active = false;
    if (blocks) void pending.then(() => discardPrefix(lease, id));
  }
  signal.addEventListener("abort", discard, { once: true });
  return {
    append(rows: readonly unknown[][]) {
      if (!active) return;
      const start = blocks;
      if (!start) timer = setTimeout(discard, prefixLifetime);
      blocks += rows.length;
      const count = rows.reduce((total, row) => total + row.length, 0);
      queued += count;
      const earlier = pending;
      pending = pending
        .then(async () => {
          if (!active) return;
          await transaction([LEASES, VIEWS], "readwrite", async (tx) => {
            const owner = await requireCurrent(tx, lease);
            if (!start) {
              if (
                owner.staging ||
                owner.history !== undefined ||
                (await result(tx.objectStore(VIEWS).getKey(key))) ||
                !(await roomForPrefix(tx))
              ) {
                active = false;
                return;
              }
              owner.staging = { id, started: Date.now() };
              tx.objectStore(LEASES).put(owner, key);
              tx.objectStore(PARTS).delete(partRange(key));
            } else if (owner.staging?.id !== id) {
              active = false;
              return;
            }
            const store = tx.objectStore(PARTS);
            for (let i = 0; i < rows.length; i++)
              store.put([start + i, rows[i]], [...key, start + i]);
            if (!(await journalAllows(tx, lease, owner))) throw new StaleView();
          });
        })
        .catch(discard)
        .finally(() => {
          queued -= count;
        });
      // Bound the queue even when a fast stream outruns a slow disk.
      if (queued >= 2304) return earlier;
    },
    discard,
    finish() {
      clearTimeout(timer);
      signal.removeEventListener("abort", discard);
      if (!blocks) return;
      return pending.then(() => (active ? { id, blocks } : undefined));
    },
  };
}

export const offlineStore = {
  async mayHaveViews() {
    // Avoid creating a database just to check an all-memory origin.
    return (
      typeof indexedDB !== "undefined" &&
      (!!connection ||
        !indexedDB.databases ||
        (await indexedDB.databases()).some((db) => db.name === DB_NAME))
    );
  },

  async claim(
    scope: string,
    key: string,
    admission: Admission = { fence: readErasureFence() },
  ): Promise<ViewLease> {
    for (;;) {
      const outcome = await transaction([LEASES, VIEWS], "readwrite", async (tx) => {
        const current = await erasures(tx);
        const changed = current.unpublished !== admission.fence;
        if (changed) acknowledgeErasure(current.unpublished);
        admission.observeOrder?.(current.latest ?? null);
        if (changed) throw new StaleView();
        const leases = tx.objectStore(LEASES);
        const existing = await leaseRecord(tx, { scope, key });
        // Read the journal under the IDB lock. A claimant cannot get a new
        // generation until the committed erase has left the journal. If the
        // erasing tab crashes before cleanup, repeating it is safe.
        const pending = pendingErasures(scope, key);
        if (pending.length) {
          await replay(tx, pending, current);
          return { pending };
        }
        if (existing && !existing.retired) {
          if (existing.staging) dropPrefix(tx, [scope, key], existing);
          return { generation: existing.generation };
        }
        const id = [scope, key];
        if (
          !existing &&
          (await result(leases.count())) >= MAX_LEASES &&
          (await result(leases.getKey(id))) === undefined
        ) {
          throw new Error("Offline view limit reached. Invalidate unused scopes to release space.");
        }
        const generation = newViewToken();
        // An orphaned payload (e.g. incompatible lease metadata) belongs to
        // a different generation even if the scope and view address match.
        discardView(tx, id);
        const record: LeaseRecord = { generation };
        if (current.latest !== undefined) {
          record.born = {
            latest: parseErasureFence(current.latest).order,
            unpublished:
              current.unpublished === undefined ? 0n : parseErasureFence(current.unpublished).order,
          };
        }
        await result(leases.put(record, id));
        return { generation };
      });
      if (outcome.pending === undefined) return { scope, key, generation: outcome.generation };
      // Remove only the intents this transaction observed, after commit.
      await finishErasures(outcome.pending);
    }
  },

  ifErasureCurrent(
    fence: string | undefined,
    effect: () => void,
    order?: string | null,
  ): Promise<boolean> {
    return transaction([], "readonly", async (tx) => {
      if ((await durableFence(tx)) !== fence) return false;
      if (order !== undefined && ((await latestErasure(tx)) ?? null) !== order) return false;
      effect();
      return true;
    });
  },

  current(lease: ViewLease): Promise<boolean> {
    return transaction([LEASES], "readonly", (tx) => matches(tx, lease));
  },

  // Run a synchronous delivery while this read transaction still holds its
  // lock. A revocation in another tab cannot commit between check and callback.
  ifCurrent(lease: ViewLease, effect: () => void): Promise<boolean> {
    return transaction([LEASES], "readonly", async (tx) => {
      return (await checkedRecord(tx, lease, effect)) !== undefined;
    });
  },

  read<T>(
    lease: ViewLease,
    newerThan?: ViewOrder,
    parts?: ViewParts<T>,
    previous?: T,
  ): Promise<StoredView<T> | undefined> {
    return transaction([LEASES, VIEWS], "readonly", async (tx) => {
      const owner = await requireCurrent(tx, lease);
      // Projection polls normally need only the compact lease, even for large views.
      if (newerThan && !newerInHistory(owner, newerThan)) return undefined;
      const id = address(lease);
      const view = storedView<T>(await result(tx.objectStore(VIEWS).get(id)));
      const store = tx.objectStore(PARTS);
      const changed =
        parts && view && previous !== undefined
          ? parts.changed(view.snapshot.value, previous)
          : undefined;
      const blocks =
        parts &&
        view &&
        (changed
          ? (
              await Promise.all(changed.map((i) => result(store.getAll(partRange([...id, i])))))
            ).flat()
          : await result(store.getAll(partRange(id))));
      if (!(await journalAllows(tx, lease, owner))) throw new StaleView();
      if (!parts || !view || !blocks) return view;
      const value = parts.read(view.snapshot.value, blocks, previous, changed);
      if (value !== undefined) return { ...view, snapshot: { ...view.snapshot, value } };
      return undefined;
    });
  },

  async save<T>(
    lease: ViewLease,
    view: StoredView<T>,
    resetBaseline = false,
    parts?: ViewParts<T>,
  ): Promise<boolean> {
    const ready = parts?.staged(view.snapshot.value);
    const prefix = ready && (await ready);
    const saved = transaction([LEASES, VIEWS], "readwrite", async (tx) => {
      const previous = await requireCurrent(tx, lease);
      const { history = null, revision } = view.snapshot;
      const key = address(lease);
      const views = tx.objectStore(VIEWS);
      if (superseded(view.snapshot, previous, resetBaseline)) return false;
      if (
        previous.staging ||
        previous.history === undefined ||
        !sameHistory(history, previous.history) ||
        (history && revision !== previous.revision)
      ) {
        const record: LeaseRecord = {
          generation: lease.generation,
          ...(previous.born === undefined ? {} : { born: previous.born }),
          history,
          ...(history && { revision }),
        };
        tx.objectStore(LEASES).put(record, key);
      }
      let grew = false;
      if (parts) {
        const prior = storedView(await result(views.get(key)))?.snapshot.value;
        const store = tx.objectStore(PARTS);
        const staged =
          prefix &&
          previous.staging?.id === prefix.id &&
          !prior &&
          (await result(store.count(partRange(key)))) === prefix.blocks
            ? prefix.blocks
            : 0;
        const update = parts.write(view.snapshot.value, prior, staged);
        grew = !(
          prior &&
          typeof prior === "object" &&
          "count" in prior &&
          typeof prior.count === "number" &&
          prior.count >= update.header.count
        );
        if (update.replace && !staged) store.delete(partRange(key));
        // Yield inside this transaction to drain queued structured clones.
        // A large route should not keep every pending put alive at once.
        let queued = 0;
        for (const [part, rows] of update.parts) {
          const id = [...key, part];
          if (!update.replace || part < staged) store.delete(partRange(id));
          if (!rows.length) continue;
          const write = store.put(update.ordered ? [part, rows] : rows, id);
          queued += rows.length;
          if (queued >= 1024) {
            await result(write);
            queued = 0;
          }
        }
        // Shorter keys sort first, so every read sees the packed base
        // followed by at most one current edit for each row in that part.
        for (const [part, edits] of update.edits) {
          for (const pair of edits) {
            const write = store.put(update.ordered ? [part, pair] : pair, [...key, part, pair[0]]);
            if (++queued >= 1024) {
              await result(write);
              queued = 0;
            }
          }
        }
        await result(
          views.put(
            {
              ...view,
              projectionScope: lease.scope,
              snapshot: { ...view.snapshot, value: update.header },
            },
            key,
          ),
        );
      } else await result(views.put(view, key));
      const count = await result(views.count());
      if (count > MAX_VIEWS) {
        const remove = await evictionKey(views, key, count);
        if (remove === undefined) throw new Error("Missing offline eviction candidate");
        discardView(tx, remove);
      }
      if (parts && grew && count > 1) {
        // The index contains only projection headers, never ordinary snapshots
        // or rows. At most MAX_VIEWS survive eviction. Checking inside this
        // transaction also serializes concurrent admissions across tabs.
        const headers = await result(views.index(PROJECTION_SCOPE).getAll());
        let local = 0,
          total = 0;
        for (const header of headers) {
          const rows = header.snapshot.value.count;
          if (!Number.isSafeInteger(rows) || rows < 0) throw new Error("Invalid projection size");
          if (header.projectionScope === lease.scope) local += rows;
          total += rows;
        }
        if (local > parts.scopeRows || total > parts.totalRows)
          throw new Error("Projection row budget exceeded");
      }
      // A fallback erase does not take this database lock. Abort the pending
      // payload and ordering updates together if it arrived during the write.
      if (!(await journalAllows(tx, lease, previous))) throw new StaleView();
      return true;
    });
    if (!prefix) return saved;
    let committed = false;
    try {
      committed = await saved;
      return committed;
    } finally {
      if (!committed) await discardPrefix(lease, prefix.id);
    }
  },

  invalidateView(lease: ViewLease, beforeErase?: BeforeErase): Promise<boolean> {
    const { scope, key, generation } = lease;
    return invalidate({ scope, key, guard: { key, generation } }, undefined, beforeErase);
  },

  invalidateScope(scope: string, lease?: ViewLease, beforeErase?: BeforeErase): Promise<boolean> {
    if (lease && lease.scope !== scope) return Promise.resolve(false);
    return invalidate(
      {
        scope,
        ...(lease && { guard: { key: lease.key, generation: lease.generation } }),
      },
      undefined,
      beforeErase,
    );
  },

  invalidateUnleased(
    scope: string,
    key: string | undefined,
    stillCurrent: () => boolean,
    beforeErase?: BeforeErase,
    admission: Admission = { fence: readErasureFence() },
    replacement?: SnapshotOrder,
  ): Promise<boolean> {
    return invalidate(
      {
        scope,
        ...(key === undefined ? {} : { key }),
        fence: admission.fence ?? null,
        ...(admission.order === undefined ? {} : { order: admission.order }),
      },
      stillCurrent,
      beforeErase,
      replacement,
    );
  },
};
