import {
  CONFIRMATIONS,
  GUARDS,
  LATEST_ERASURE,
  LEASES,
  openOfflineDatabase,
  result,
  transact,
  UNPUBLISHED_ERASURE,
  VIEWS,
} from "./offline-database.js";
import {
  type EraseTarget,
  finishErasures,
  parseErasureFence,
  pendingErasures,
  rememberErasure,
  seenErasureKey,
} from "./offline-erasure.js";
import { newerInHistory, sameHistory, superseded } from "./offline-transitions.js";
import { decimalCounter } from "./protocol.js";
import type { WatchSnapshot } from "./watch.js";

export interface StoredView<T> {
  readonly snapshot: WatchSnapshot<T>;
  readonly confirmedAt: number;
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

const MAX_VIEWS = 64;
const MAX_LEASES = 512;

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

async function transaction<T>(
  stores: string[],
  mode: IDBTransactionMode,
  work: (tx: IDBTransaction) => Promise<T>,
): Promise<T> {
  return transact(await openOfflineDatabase(true), [...stores, GUARDS], mode, work);
}

type Address = Pick<ViewLease, "scope" | "key">;

function address({ scope, key }: Address) {
  return [scope, key];
}

interface LeaseRecord {
  generation: string;
  // Leases created before the first erasure start at zero.
  born?: { latest: bigint; unpublished: bigint };
  // A denied view with an unreadable journal keeps only a witness for an
  // already-queued, conditional scope erase. It cannot authorize reads/writes.
  retired?: true;
  // null records an established history-less stream; only identified
  // histories give their revisions a common ordering.
  history?: WatchSnapshot<unknown>["history"];
  revision?: bigint;
  coverage?: number;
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

function erase(tx: IDBTransaction, { scope, key }: EraseTarget, selected?: IDBValidKey[]) {
  // All string view keys sort below the empty array at the upper bound.
  const range = key === undefined ? scopeRange(scope) : [scope, key];
  for (const address of selected ?? [range]) {
    tx.objectStore(LEASES).delete(address);
    tx.objectStore(VIEWS).delete(address);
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
  const database = previous?.database ?? crypto.getRandomValues(new Uint32Array(4)).join("-");
  current.latest = `${database}:${(previous?.order ?? 0n) + 1n}`;
  tx.objectStore(GUARDS).put(current.latest, LATEST_ERASURE);
  return current.latest;
}

export interface Admission {
  fence: string | undefined;
  order?: string | null;
  observeOrder?: (order: string | null) => void;
  observeView?: (history: NonNullable<LeaseRecord["history"]>, revision: bigint) => void;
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
): Promise<boolean> {
  function notify(tx?: IDBTransaction, latest?: string) {
    beforeErase?.(
      !!tx,
      tx && latest
        ? () => {
            tx.objectStore(GUARDS).put(latest, UNPUBLISHED_ERASURE);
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
    const valid =
      !target.guard || (!issuer?.retired && issuer?.generation === target.guard.generation);
    let pending: ReturnType<typeof pendingErasures> = [];
    let journalUnreadable = false;
    try {
      pending = pendingErasures(target.scope, target.key);
    } catch {
      journalUnreadable = true;
    }
    if (pending.length) await replay(tx, pending, current);
    const chosen = valid ? await select(tx, target, current) : undefined;
    const removed = chosen !== undefined && stillCurrent();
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

/** Minimum saved state required before discarding a confirmation. */
export interface SavedViewRequirement {
  readonly lease: ViewLease;
  readonly history: NonNullable<WatchSnapshot<unknown>["history"]>;
  readonly revision: bigint;
  readonly accepts?: (value: unknown) => boolean;
}

export async function savedViewMatches(tx: IDBTransaction, required: SavedViewRequirement) {
  const { lease, history, revision, accepts } = required;
  const owner = await checkedRecord(tx, lease);
  if (!owner || !history || !sameHistory(owner.history, history) || !u64(revision)) return false;
  const stored = storedView(await result(tx.objectStore(VIEWS).get(address(lease))));
  return (
    !!stored &&
    sameHistory(stored.snapshot.history, history) &&
    owner.revision === stored.snapshot.revision &&
    stored.snapshot.revision >= revision &&
    (await journalAllows(tx, lease, owner)) &&
    (!accepts || accepts(stored.snapshot.value) === true)
  );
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

export type ViewOrder = Pick<LeaseRecord, "history" | "revision" | "coverage"> & {
  /** The lease has a revision, but the screen needs its payload. */
  missing?: boolean;
};

export { newerInHistory, sameHistory, superseded };

export const offlineStore = {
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
          if (existing.history && u64(existing.revision))
            admission.observeView?.(existing.history, existing.revision);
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
        const generation = crypto.getRandomValues(new Uint32Array(4)).join("-");
        // An orphaned payload (e.g. incompatible lease metadata) belongs to
        // a different generation even if the scope and view address match.
        tx.objectStore(VIEWS).delete(id);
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

  // The lease records the saved order even when the payload was evicted
  // or the projecting tab already has this revision in memory.
  read<T>(
    lease: ViewLease,
    newerThan?: ViewOrder,
    observeOrder?: (history: ViewOrder["history"], revision: bigint | undefined) => void,
  ): Promise<StoredView<T> | undefined> {
    return transaction([LEASES, VIEWS], "readonly", async (tx) => {
      const owner = await requireCurrent(tx, lease);
      // Projection polls normally need only the compact lease, even for large views.
      observeOrder?.(owner.history, owner.revision);
      if (newerThan && !newerInHistory(owner, newerThan)) return undefined;
      const record: StoredView<T> | undefined = await result(
        tx.objectStore(VIEWS).get(address(lease)),
      );
      if (!(await journalAllows(tx, lease, owner))) throw new StaleView();
      return storedView(record);
    });
  },

  save<T>(
    lease: ViewLease,
    view: StoredView<T>,
    resetBaseline = false,
    coverage?: number,
    onSuperseded?: (order: ViewOrder) => void,
    sameVersion?: (saved: T, next: T) => boolean,
  ): Promise<boolean> {
    return transaction([LEASES, VIEWS], "readwrite", async (tx) => {
      const previous = await requireCurrent(tx, lease);
      const { history = null, revision } = view.snapshot;
      const key = address(lease);
      const views = tx.objectStore(VIEWS);
      if (superseded(view.snapshot, previous, resetBaseline)) {
        onSuperseded?.(previous);
        return false;
      }
      // The live result is current, but a peer may have saved more of this
      // revision. Keep that payload unless it was evicted since the last save.
      if (
        coverage !== undefined &&
        newerInHistory(previous, { history, revision, coverage }) &&
        (await result(views.getKey(key))) !== undefined
      )
        return true;
      // Another driver's write can advance the database revision without
      // changing this route. Keep the wider payload under the new revision
      // only when the application can prove both views have the same version.
      if (
        sameVersion &&
        history &&
        sameHistory(history, previous.history) &&
        coverage !== undefined &&
        previous.coverage !== undefined &&
        previous.coverage > coverage
      ) {
        const saved = storedView<T>(await result(views.get(key)));
        if (
          saved &&
          saved.snapshot.revision === previous.revision &&
          sameHistory(history, saved.snapshot.history) &&
          sameVersion(saved.snapshot.value, view.snapshot.value)
        ) {
          view = { ...view, snapshot: { ...view.snapshot, value: saved.snapshot.value } };
          coverage = previous.coverage;
        }
      }
      if (
        previous.history === undefined ||
        !sameHistory(history, previous.history) ||
        (history && (revision !== previous.revision || coverage !== previous.coverage))
      ) {
        const record: LeaseRecord = {
          generation: lease.generation,
          ...(previous.born === undefined ? {} : { born: previous.born }),
          history,
          ...(history && { revision }),
          ...(history && coverage !== undefined && { coverage }),
        };
        tx.objectStore(LEASES).put(record, key);
      }
      await result(views.put(view, key));
      const count = await result(views.count());
      if (count > MAX_VIEWS) {
        const remove = await evictionKey(views, key, count);
        if (remove === undefined) throw new Error("Missing offline eviction candidate");
        await result(views.delete(remove));
      }
      // A fallback erase does not take this database lock. Abort the pending
      // payload and ordering updates together if it arrived during the write.
      if (!(await journalAllows(tx, lease, previous))) throw new StaleView();
      return true;
    });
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
    );
  },
};
