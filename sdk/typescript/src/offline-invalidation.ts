import { erasureJournalKey, seenErasureKey } from "./offline-erasure.js";

/** Notifications clear idle screens. IndexedDB generations decide whether work may publish. */
interface Notice {
  scope: string;
  key?: string;
}

interface Listener extends Notice {
  clear(): void;
  refresh?(): Promise<void>;
  recheck(matchingErasure?: boolean, resume?: boolean): void;
}

const listeners = new Set<Listener>();
const channelName = "flower.offline-views.v1";
const noticeKey = "flower.offline-notice.v1";
let channel: BroadcastChannel | undefined;

// A single opaque stamp also fences online-only delivery while IndexedDB is
// temporarily unreachable. It contains neither view keys nor account data.
const stampKey = "flower.offline-revocation.v1";

function newStamp() {
  return crypto.getRandomValues(new Uint32Array(4)).join("-");
}

export function revocationStamp(): string | undefined {
  try {
    const storage = globalThis.window?.localStorage;
    if (!storage) return undefined;
    let stamp = storage.getItem(stampKey);
    if (stamp === null) {
      stamp = newStamp();
      storage.setItem(stampKey, stamp);
    }
    return stamp;
  } catch {
    return undefined;
  }
}

export function markRevocation(value = newStamp()): string | undefined {
  try {
    const storage = globalThis.window?.localStorage;
    if (!storage) return;
    storage.setItem(stampKey, value);
    return value;
  } catch {
    // At quota, removing the old stamp also invalidates holders of that stamp.
    try {
      globalThis.window?.localStorage?.removeItem(stampKey);
    } catch {
      /* Storage is disabled. */
    }
  }
}

function matching(notice: Notice) {
  return [...listeners].filter(
    (listener) =>
      listener.scope === notice.scope && (notice.key === undefined || listener.key === notice.key),
  );
}

function openChannel(): BroadcastChannel | undefined {
  try {
    if (
      (typeof window !== "undefined" || typeof indexedDB !== "undefined") &&
      typeof BroadcastChannel !== "undefined"
    ) {
      return new BroadcastChannel(channelName);
    }
  } catch {
    // Storage-restricted contexts can still use the online watch.
  }
  return undefined;
}

function recheckAll() {
  for (const listener of listeners) listener.recheck();
}

function onStorage(event: StorageEvent) {
  // The writer stamps the revocation while its IndexedDB write transaction
  // holds the lock. A reader triggered here sees its final outcome, even if
  // the writer closes before it can broadcast. A queued erase has a similar
  // durable witness when its fallback journal is written.
  if (
    (event.key === stampKey && event.oldValue !== null) ||
    event.key === seenErasureKey ||
    (event.key === erasureJournalKey && event.newValue !== null)
  ) {
    recheckAll();
    return;
  }
  if (
    event.key === noticeKey &&
    (!channel || event.newValue === null || event.newValue.startsWith("storage:"))
  )
    recheckAll();
}

function onPageShow(event: PageTransitionEvent) {
  // Frozen pages may resume without receiving messages sent while they were away.
  if (event.persisted) {
    for (const listener of listeners) listener.recheck(false, true);
  }
}

export function listen(listener: Listener) {
  if (listeners.size === 0) {
    globalThis.window?.addEventListener?.("storage", onStorage);
    globalThis.window?.addEventListener?.("pageshow", onPageShow);
    channel = openChannel();
    if (channel) {
      channel.onmessage = ({ data }) => {
        if (
          typeof data?.scope !== "string" ||
          (data.key !== undefined && typeof data.key !== "string")
        )
          return;
        for (const other of matching(data)) other.recheck(true);
      };
    }
  }
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
    if (!listeners.size) {
      globalThis.window?.removeEventListener?.("storage", onStorage);
      globalThis.window?.removeEventListener?.("pageshow", onPageShow);
      channel?.close();
      channel = undefined;
    }
  };
}

export function clearLocalScope(scope: string) {
  for (const listener of matching({ scope })) listener.clear();
}

export async function refreshProjectedViews(scope: string) {
  await Promise.all(matching({ scope }).map((listener) => listener.refresh?.()));
}

export function announce(notice: Notice, origin?: Listener["recheck"]) {
  const sender = channel ?? openChannel();
  let posted = false;
  try {
    if (sender) {
      sender.postMessage(notice);
      posted = true;
    }
  } catch {
    // A closing or restricted channel can reject a post after construction.
  } finally {
    if (sender !== channel) sender?.close();
  }
  // Pulse after erasure, so an idle tab without a working channel checks the
  // committed generations. Keep personal view addresses out of Web Storage.
  try {
    globalThis.window?.localStorage?.setItem(
      noticeKey,
      (posted ? "broadcast:" : "storage:") + newStamp(),
    );
  } catch {
    try {
      globalThis.window?.localStorage?.removeItem(noticeKey);
    } catch {
      /* Storage is disabled. */
    }
  }
  for (const listener of matching(notice)) {
    if (listener.recheck !== origin) listener.recheck(true);
  }
}
