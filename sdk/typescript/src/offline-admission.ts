import { markRevocation, revocationStamp, stampKey } from "./offline-invalidation.js";

// While a tab is waiting for its scope lock, a revocation in another tab can
// overtake it. Keep a bounded history of erasures, identified by opaque digests
// of their addresses. A gap in that history requires a fresh subscription.
const prefix = "flower2:";
const limit = 64;
// Previous SDKs used this stamp to recognize a writer outside their admission protocol.
const previousUnlockedKey = "flower.offline-unlocked-revocation.v1";
type Erasure = [id: string, address: string];
interface History {
  epoch: string;
  entries: Erasure[];
}

function history(stamp: string): History {
  // A legacy or uncoordinated erase replaces the whole stamp with a random value.
  // Keep that boundary even after subsequent coordinated erasures.
  if (!stamp.startsWith(prefix)) {
    if (!/^[0-9]+(?:-[0-9]+){3}$/.test(stamp)) throw new Error("Unknown offline revocation stamp");
    return { epoch: stamp, entries: [] };
  }
  const state = JSON.parse(stamp.slice(prefix.length)) as History;
  if (
    !state ||
    typeof state.epoch !== "string" ||
    !/^[0-9]+(?:-[0-9]+){3}$/.test(state.epoch) ||
    !Array.isArray(state.entries) ||
    state.entries.length > limit ||
    !state.entries.every(
      (e) =>
        Array.isArray(e) &&
        e.length === 2 &&
        typeof e[0] === "string" &&
        /^[0-9a-f-]{36}$/.test(e[0]) &&
        typeof e[1] === "string" &&
        /^[0-9a-f]{64}$/.test(e[1]),
    ) ||
    new Set(state.entries.map(([id]) => id)).size !== state.entries.length
  )
    throw new Error("Invalid offline admission history");
  return state;
}

async function digest(scope: string, key?: string) {
  const bytes = new TextEncoder().encode(JSON.stringify([scope, key ?? null]));
  const hash = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
  return Array.from(hash, (byte) => byte.toString(16).padStart(2, "0")).join("");
}

// Prepare Web Crypto before entering IndexedDB. At the point where a guarded
// erase is accepted, publish its witness synchronously under the write lock.
// A tab can close before any promise continuation following the commit.
export async function prepareErasure(scope: string, key: string | undefined, locked: boolean) {
  let address: string | undefined;
  if (locked) {
    try {
      address = await digest(scope, key);
    } catch {
      // Unavailable Web Crypto falls back to invalidating all pending admissions.
    }
  }
  return (inTransaction: boolean) => {
    markRevocation(previousUnlockedKey);
    if (inTransaction && address !== undefined) {
      try {
        const previous = revocationStamp();
        if (previous !== undefined) {
          const state = history(previous);
          if (state.entries.length === limit) state.entries.shift();
          state.entries.push([crypto.randomUUID(), address]);
          const stamp = markRevocation(stampKey, prefix + JSON.stringify(state));
          if (stamp !== undefined) return stamp;
          // A full history may exceed quota. A small epoch still fences every
          // earlier admission and gives this refusal a usable receipt.
        }
      } catch {
        // Start a new epoch when the preceding history is unreadable.
      }
    }
    return markRevocation();
  };
}

export function captureAdmission(stamp = revocationStamp()) {
  if (stamp === undefined) return;
  try {
    const { epoch, entries } = history(stamp);
    return { epoch, last: entries.at(-1)?.[0] };
  } catch {
    return;
  }
}

type Admission = NonNullable<ReturnType<typeof captureAdmission>>;

export function stillCoordinated(admission: Admission): boolean {
  return captureAdmission()?.epoch === admission.epoch;
}

export async function canAdmit(admission: Admission, scope: string, key: string): Promise<boolean> {
  try {
    const stamp = revocationStamp();
    if (stamp === undefined) return false;
    const { epoch, entries } = history(stamp);
    if (epoch !== admission.epoch) return false;
    if (admission.last === entries.at(-1)?.[0]) return true;
    const last = entries.findIndex(([id]) => id === admission.last);
    if (last < 0 && (admission.last !== undefined || entries.length === limit)) return false;
    const [scopeAddress, viewAddress] = await Promise.all([digest(scope), digest(scope, key)]);
    return entries
      .slice(last + 1)
      .every(([, address]) => address !== scopeAddress && address !== viewAddress);
  } catch {
    return false;
  }
}

export async function withScopeLock<T>(
  scope: string,
  mode: LockMode,
  work: (locked: boolean) => Promise<T>,
): Promise<T> {
  let entered = false;
  try {
    const locks =
      typeof window !== "undefined" || typeof indexedDB !== "undefined"
        ? globalThis.navigator?.locks
        : undefined;
    if (locks) {
      return await locks.request(
        `flower.offline-admission.v1:${scope}`,
        { mode, signal: AbortSignal.timeout(5_000) },
        () => {
          entered = true;
          return work(true);
        },
      );
    }
  } catch (error) {
    // A user-held lock or restricted context must not block watching forever.
    // Once entered, a storage failure belongs to the operation, never rerun it.
    if (entered) throw error;
  }
  return work(false);
}
