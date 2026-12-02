import { isLegacyNumericView, isLegacyOriginScope } from "./offline-key.js";

/** Durable fallback for a failed IndexedDB erase. Entries contain only local
 * view addresses and generation stamps; snapshot data stays in IndexedDB. */
export interface EraseTarget {
  scope: string;
  key?: string;
  guard?: { key: string; generation: string };
  // An unleased refusal covers generations born by the last durable fence it observed.
  fence?: string | null;
  // Without a Web Storage stamp, use the order of every physical erase.
  order?: string | null;
}

interface Intent extends EraseTarget {
  id: string;
}

export const seenErasureKey = "flower.offline-seen-erasure.v1";
export const erasureJournalKey = "flower.offline-pending-erasures.v1";
const LIMIT = 64;

const fenceFormat = /^([0-9]+(?:-[0-9]+){3}):([1-9][0-9]*)$/;

export function parseErasureFence(fence: string) {
  const [, database, order] = fenceFormat.exec(fence) ?? [];
  if (!database || !order) throw new Error("Invalid offline erasure fence");
  return { database, order: BigInt(order) };
}

function nonempty(value: unknown): value is string {
  return typeof value === "string" && value.length > 0;
}

function record(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function validIntent(item: unknown): item is Intent {
  if (!record(item) || !nonempty(item.id) || !nonempty(item.scope)) return false;
  const { key, guard, fence, order } = item;
  if (
    ![fence, order].every(
      (value) => value == null || (typeof value === "string" && fenceFormat.test(value)),
    )
  )
    return false;
  if (key !== undefined && !nonempty(key)) return false;
  return (
    guard === undefined ||
    (record(guard) &&
      nonempty(guard.key) &&
      nonempty(guard.generation) &&
      (key === undefined || guard.key === key))
  );
}

function read(storage: Storage): Intent[] {
  const value = storage.getItem(erasureJournalKey);
  if (value === null) return [];
  const intents: unknown = JSON.parse(value);
  if (
    !Array.isArray(intents) ||
    intents.length > LIMIT ||
    !intents.every(validIntent) ||
    new Set(intents.map((item) => item.id)).size !== intents.length
  )
    throw new Error("Invalid offline erasure journal");
  return intents;
}

export function pendingErasures(scope: string, key?: string): Intent[] {
  // The pending erase may have been recorded by another tab while IndexedDB
  // was down. An unreadable journal provides no evidence that a lease is safe.
  const storage = globalThis.localStorage;
  if (!storage) throw new Error("Offline erasure journal is unavailable");
  return read(storage).filter(
    (item) =>
      item.scope === scope && (key === undefined || item.key === undefined || item.key === key),
  );
}

// localStorage has no compare-and-swap. Serialize changes to the single
// bounded journal; normal IndexedDB operations never need a Web Lock.
async function update(openedCurrentSchema: boolean, edit: (items: Intent[]) => Intent[]) {
  const locks = globalThis.navigator?.locks;
  if (!locks || !globalThis.localStorage)
    throw new Error("Durable offline erasure retry is unavailable");
  await locks.request(erasureJournalKey, { signal: AbortSignal.timeout(5_000) }, () => {
    const storage = globalThis.localStorage;
    const items = read(storage);
    // Older tabs can still enqueue after migration. Keep scope-wide intents:
    // v3 can verify even those guarded by a migrated numeric generation.
    const live = openedCurrentSchema
      ? items.filter(
          (item) =>
            !isLegacyOriginScope(item.scope) &&
            (item.key === undefined || !isLegacyNumericView(item.key)),
        )
      : items;
    const next = edit(live.length === items.length ? items : live);
    if (next === items) return;
    if (next.length) storage.setItem(erasureJournalKey, JSON.stringify(next));
    else storage.removeItem(erasureJournalKey);
  });
}

// A broader erase subsumes another only when it also runs under the same
// generation guard, or unconditionally.
function covers(outer: EraseTarget, inner: EraseTarget): boolean {
  return (
    outer.scope === inner.scope &&
    (outer.fence === undefined || outer.fence === inner.fence) &&
    (outer.order === undefined || outer.order === inner.order) &&
    (outer.key === undefined || outer.key === inner.key) &&
    (!outer.guard ||
      (outer.guard.key === inner.guard?.key && outer.guard.generation === inner.guard.generation))
  );
}

export function rememberErasure(
  target: EraseTarget,
  stillCurrent: () => boolean,
  openedCurrentSchema: boolean,
) {
  return update(openedCurrentSchema, (items) => {
    if (!stillCurrent() || items.some((item) => covers(item, target))) return items;
    const keep = items.filter((item) => !covers(target, item));
    if (keep.length >= LIMIT) throw new Error("Offline erasure retry limit reached");
    // In-flight cleanup of a narrower erase must not consume its replacement.
    return [...keep, { ...target, id: crypto.getRandomValues(new Uint32Array(4)).join("-") }];
  });
}

export function finishErasures(done: Intent[]) {
  const ids = new Set(done.map((item) => item.id));
  return update(true, (items) => items.filter((item) => !ids.has(item.id)));
}
