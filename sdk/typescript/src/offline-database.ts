// Version 5 adds local views to the existing journal. No pending action,
// retry, or dispatch lease needs copying or re-encoding during this upgrade.
const DATABASE = "flower.offline-actions";
const VERSION = 5;
const LEGACY_VIEWS = "flower.offline-views";
const TIMEOUT_MS = 5_000;
export const BINDINGS = "bindings";
export const RECORDS = "records";
export const META = "scopes";
export const LEASES = "leases";
export const GUARDS = "guards";
export const LATEST_ERASURE = "latest";
export const UNPUBLISHED_ERASURE = "unpublished";
export const VIEWS = "views";
export const CONFIRMATIONS = "confirmations";
export const PARTS = "viewParts";
export const PROJECTION_SCOPE = "projectionScope";
export const STAGING = "staging";
const legacyStores = [GUARDS, LEASES, VIEWS];
export const viewStores = [...legacyStores, PARTS];

function upgrade(db: IDBDatabase, previous: number, tx: IDBTransaction) {
  if (previous === 0) {
    const records = db.createObjectStore(RECORDS, { keyPath: ["scope", "id"] });
    records.createIndex("page", ["scope", "sequence"], { unique: true });
    records.createIndex("intent", ["scope", "intentId"], { unique: true });
    records.createIndex("lane", ["scope", "lane", "sequence"]);
    records.createIndex("status", ["scope", "data.status", "sequence"]);
    // Share ordering across contracts, but select this worker's commands before the batch limit.
    records.createIndex("due", ["scope", "data.contract", "due", "sequence"]);
    db.createObjectStore(META);
    db.createObjectStore(BINDINGS);
  } else {
    // v6 has projection blocks, v7 has guarded commands. Only v8 understands
    // both layouts. Reject unknown indexes without touching pending commands.
    if (
      previous < 4 ||
      (previous > 5 && db.version !== 8) ||
      ![RECORDS, META, BINDINGS].every((s) => db.objectStoreNames.contains(s))
    )
      return false;
    const records = tx.objectStore(RECORDS);
    if (
      !records.indexNames.contains("due") ||
      JSON.stringify(records.index("due").keyPath) !==
        JSON.stringify(["scope", "data.contract", "due", "sequence"])
    )
      return false;
  }
  if (previous < 5) {
    db.createObjectStore(GUARDS);
    db.createObjectStore(LEASES);
    db.createObjectStore(VIEWS).createIndex(CONFIRMATIONS, "confirmedAt");
  } else if (![GUARDS, LEASES, VIEWS].every((name) => db.objectStoreNames.contains(name))) {
    return false;
  }
  return true;
}

function connect(name: string, version: number, initialize: typeof upgrade) {
  return new Promise<IDBDatabase>((resolve, reject) => {
    const req = indexedDB.open(name, version);
    let abandoned = false;
    const fail = () => {
      abandoned = true;
      clearTimeout(timer);
      reject(new Error("Cannot open the offline database"));
    };
    const timer = setTimeout(fail, TIMEOUT_MS);
    req.onerror = req.onblocked = fail;
    req.onupgradeneeded = ({ oldVersion }) => {
      if (abandoned || !req.transaction || !initialize(req.result, oldVersion, req.transaction))
        req.transaction?.abort();
    };
    req.onsuccess = () => {
      clearTimeout(timer);
      const db = req.result;
      if (abandoned) return db.close();
      db.onversionchange = () => db.close();
      resolve(db);
    };
  });
}

// Work may await only IndexedDB requests inside this transaction. A successful
// request can still be rolled back, e.g. if the browser reports a quota failure.
export async function transact<T>(
  db: IDBDatabase,
  stores: string[],
  mode: IDBTransactionMode,
  work: (tx: IDBTransaction) => Promise<T>,
  { strict = false, timeout = true } = {},
): Promise<T> {
  const tx = db.transaction(
    stores,
    mode,
    strict && mode === "readwrite" ? { durability: "strict" } : {},
  );
  let timer: ReturnType<typeof setTimeout> | undefined;
  const done = new Promise<void>((resolve, reject) => {
    tx.oncomplete = () => resolve();
    tx.onabort = () => reject(tx.error ?? new Error("Offline storage transaction aborted"));
    if (timeout)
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

export function result<T>(request: IDBRequest<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });
}

const MIGRATION = "legacy-views";
async function migration(tx: IDBTransaction) {
  const state: unknown = await result(tx.objectStore(GUARDS).get(MIGRATION));
  if (state !== undefined && state !== "copied" && state !== "ready")
    throw new Error("Unknown offline view migration state");
  return state;
}

// Upgrade the old database to freeze v1 writers. Copy one payload at a time
// so large routes never need to coexist in memory. Until the copied marker
// commits, a crash can safely restart the copy from the immutable source.
async function copyViews(source: IDBDatabase, db: IDBDatabase) {
  const keys = await transact(source, [VIEWS], "readonly", (tx) =>
    result(tx.objectStore(VIEWS).getAllKeys()),
  );
  for (const key of keys) {
    const value = await transact(source, [VIEWS], "readonly", (tx) =>
      result(tx.objectStore(VIEWS).get(key)),
    );
    const finished = await transact(
      db,
      [GUARDS, VIEWS],
      "readwrite",
      async (tx) => {
        // Another tab may already have completed migration, including an
        // intervening logout. Never restore an old payload over its changes.
        if (await migration(tx)) return true;
        tx.objectStore(VIEWS).put(value, key);
        return false;
      },
      { strict: true },
    );
    if (finished) return;
  }
  const [keysByLease, leases, latest, unpublished] = await transact(
    source,
    [GUARDS, LEASES],
    "readonly",
    (tx) =>
      Promise.all([
        result(tx.objectStore(LEASES).getAllKeys()),
        result(tx.objectStore(LEASES).getAll()),
        result(tx.objectStore(GUARDS).get(LATEST_ERASURE)),
        result(tx.objectStore(GUARDS).get(UNPUBLISHED_ERASURE)),
      ]),
  );
  await transact(
    db,
    [GUARDS, LEASES],
    "readwrite",
    async (tx) => {
      if (await migration(tx)) return;
      const guards = tx.objectStore(GUARDS);
      for (const [index, key] of keysByLease.entries())
        tx.objectStore(LEASES).put(leases[index], key);
      if (latest !== undefined) guards.put(latest, LATEST_ERASURE);
      if (unpublished !== undefined) guards.put(unpublished, UNPUBLISHED_ERASURE);
      guards.put("copied", MIGRATION);
    },
    { strict: true },
  );
}

async function migrateViews(db: IDBDatabase) {
  const state = await transact(db, [GUARDS], "readonly", migration);
  if (state === "ready") return;
  const source = await connect(
    LEGACY_VIEWS,
    2,
    (legacy, previous) =>
      previous === 0 || legacyStores.every((name) => legacy.objectStoreNames.contains(name)),
  );
  try {
    if (source.objectStoreNames.length) {
      if (!state) await copyViews(source, db);
      // A restart after the copy retries only cleanup. Keep the v2 database
      // empty so an old tab cannot create a separate v1 cache again.
      await transact(
        source,
        legacyStores,
        "readwrite",
        async (tx) => {
          for (const name of legacyStores) tx.objectStore(name).clear();
        },
        { strict: true },
      );
    }
    await transact(
      db,
      [GUARDS],
      "readwrite",
      (tx) => result(tx.objectStore(GUARDS).put("ready", MIGRATION)),
      { strict: true },
    );
  } finally {
    source.close();
  }
}

export async function mayHaveOfflineViews() {
  if (typeof indexedDB === "undefined") return false;
  return (
    !!connection ||
    !indexedDB.databases ||
    (await indexedDB.databases()).some((db) => db.name === DATABASE || db.name === LEGACY_VIEWS)
  );
}

function upgradeProjections(db: IDBDatabase, previous: number, tx: IDBTransaction) {
  if (!upgrade(db, previous, tx)) return false;
  const leases = tx.objectStore(LEASES);
  const views = tx.objectStore(VIEWS);
  if (previous === 6) {
    return (
      db.objectStoreNames.contains(PARTS) &&
      leases.indexNames.contains(STAGING) &&
      leases.index(STAGING).keyPath === "staging.started" &&
      views.indexNames.contains(PROJECTION_SCOPE) &&
      views.index(PROJECTION_SCOPE).keyPath === PROJECTION_SCOPE
    );
  }
  leases.createIndex(STAGING, "staging.started");
  views.createIndex(PROJECTION_SCOPE, PROJECTION_SCOPE);
  db.createObjectStore(PARTS);
  return true;
}

let connection: Promise<IDBDatabase> | undefined;
const migrations = new WeakMap<IDBDatabase, Promise<void>>();

export async function openOfflineDatabase(withViews: boolean): Promise<IDBDatabase> {
  if (!connection) {
    // Projection blocks extend the plain journal (5 → 6) or guarded journal
    // (7 → 8). The upgrade commits in the same versionchange transaction.
    const opening = connect(DATABASE, VERSION + 1, upgradeProjections);
    connection = opening;
    opening.then(
      (db) => {
        db.onversionchange = db.onclose = () => {
          if (connection === opening) connection = undefined;
          db.close();
        };
      },
      () => {
        if (connection === opening) connection = undefined;
      },
    );
  }
  const db = await connection;
  // A full cache or a blocked old tab must not prevent journal recovery.
  if (withViews) {
    let ready = migrations.get(db);
    if (!ready) {
      ready = migrateViews(db);
      migrations.set(db, ready);
      void ready.catch(() => migrations.delete(db));
    }
    await ready;
  }
  return db;
}
