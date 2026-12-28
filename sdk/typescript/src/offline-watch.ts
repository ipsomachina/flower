import {
  canAdmit,
  captureAdmission,
  prepareErasure,
  stillCoordinated,
  withScopeLock,
} from "./offline-admission.js";
import { announce, clearLocalScope, listen, revocationStamp } from "./offline-invalidation.js";
import type { OfflineScope } from "./offline-key.js";
import { pageScopeChanged } from "./offline-pages.js";
import {
  offlineStore,
  readErasureFence,
  type SavedViewRequirement,
  StaleView,
  type StoredView,
  sameHistory,
  type ViewLease,
  type ViewOrder,
  type ViewParts,
} from "./offline-store.js";
import { defaultTransitions, type OfflineTransitions } from "./offline-transitions.js";
import type { CallError } from "./protocol.js";
import {
  credentialsUnavailable,
  isWatchScopeChanged,
  type LiveWatch,
  unavailableCredentialsError,
  type WatchOptions,
  type WatchSnapshot,
} from "./watch.js";

export type OfflineView<T> =
  | { readonly kind: "empty" }
  | (({ readonly kind: "cached" } | { readonly kind: "confirmed" }) & StoredView<T>);

export interface OfflineWatchOptions<T, E> {
  transitions?: () => OfflineTransitions | undefined;
  scope: OfflineScope;
  version: string;
  onState: (state: OfflineView<T>) => void;
  onError?: (error: CallError<E>, reconnecting: boolean) => void;
  onStorageError?: (error: unknown) => void;
  signal?: AbortSignal;
}

interface ErasureReceipt {
  order: string | null | undefined;
  stamp: string | undefined;
  fence: string | undefined;
}

export interface OfflineSubscription<T> {
  readonly latest: OfflineView<T> | undefined;
  cancel(): void;
}

export interface RemovableSubscription<T> extends OfflineSubscription<T> {
  /** Stop this subscription and erase only its current saved view. */
  purge(): Promise<void>;
}

/** Internal guard for an application retiring evidence that protects a saved view. */
export interface SavedViewSubscription<T> extends OfflineSubscription<T> {
  isSaved(): Promise<boolean>;
}

type Capture = () => SavedViewRequirement | undefined;
const captures = new WeakMap<OfflineSubscription<unknown>, Capture>();

// Keep the lease private to the SDK. Neither the application nor a cancelled
// subscription needs to hold the generation, view address or session hooks.
export function captureSavedView(view: OfflineSubscription<unknown>) {
  return captures.get(view)?.();
}

// A retained, finished subscription should own only its terminal state. In
// particular it must release the observer, credential provider and wired request.
function subscriptionHandle<T>(
  source:
    | (RemovableSubscription<T> & SavedViewSubscription<T> & { savedView: Capture })
    | undefined,
) {
  let terminal: OfflineView<T> | undefined;
  const subscription: RemovableSubscription<T> & SavedViewSubscription<T> = {
    get latest() {
      return source ? source.latest : terminal;
    },
    purge() {
      return source?.purge() ?? Promise.reject(new StaleView());
    },
    cancel() {
      source?.cancel();
      terminal = undefined;
    },
    isSaved() {
      return source?.isSaved() ?? Promise.resolve(false);
    },
  };
  captures.set(subscription, () => source?.savedView());
  return {
    subscription,
    finish(state?: OfflineView<T>) {
      source = undefined;
      terminal = state;
    },
  };
}

export async function invalidateOfflineScope(scope: string): Promise<void> {
  const removal = withScopeLock(scope, "exclusive", async (locked) => {
    const mark = await prepareErasure(scope, undefined, locked);
    try {
      await offlineStore.invalidateScope(scope, undefined, (inTransaction, recordUnpublished) => {
        if (mark(inTransaction) === undefined) {
          recordUnpublished?.();
          announce({ scope });
        }
      });
    } finally {
      announce({ scope });
    }
  });
  clearLocalScope(scope);
  await removal;
}

// A caller without Web Storage can still compare the database order it
// last observed in this document with the order at admission.
let lastObservedOrder: string | null = null;

export function startOfflineWatch<T, E>(
  scope: string,
  key: string,
  identity: AbortSignal,
  canRestore: (identity: AbortSignal) => boolean,
  subscribe: (
    options: WatchOptions<T, E>,
    onAccessRefused: () => void,
    behindView: (snapshot: WatchSnapshot<unknown>) => boolean,
    initial?: WatchSnapshot<T>,
    lease?: ViewLease,
  ) => LiveWatch<T>,
  options: Pick<
    OfflineWatchOptions<T, E>,
    "onState" | "onError" | "onStorageError" | "transitions"
  > & {
    scopeChangeCode?: string;
    matchesScope?(value: T): boolean;
    refreshOnProjection?: boolean;
    parts?: ViewParts<T>;
    mode?: "live" | "once" | "cached";
    memory?: boolean;
    resumeFromCache?: (snapshot: WatchSnapshot<T>) => boolean;
    coverage?(value: T): number;
    sameVersion?(saved: T, next: T): boolean;
  },
  external?: AbortSignal,
  store = offlineStore,
): RemovableSubscription<T> & SavedViewSubscription<T> {
  const rules = () => options.transitions?.() ?? defaultTransitions;
  let active = true;
  let refused = false;
  let erasing: Promise<ErasureReceipt | undefined> | undefined;
  let streamEnded = false;
  let received = false;
  let order: ViewOrder = {};
  let connected = false;
  let baseline = 0;
  let unpublishedReset = false;
  let reportingError = false;
  let pendingError: { error: CallError<E>; reconnecting: boolean; baseline: number } | undefined;
  let writing = false;
  let resetBaseline = false;
  let rejectedOrder: ViewOrder | undefined;
  let savedHistory: WatchSnapshot<T>["history"];
  let awaitingReset: ViewOrder | undefined;
  let pending: StoredView<T> | undefined;
  let latest: OfflineView<T> | undefined;
  let watch: LiveWatch<T> | undefined;
  let initial: WatchSnapshot<T> | undefined;
  let lease: ViewLease | undefined;
  let starting: Promise<void> | undefined;
  let unlisten: (() => void) | undefined;
  let peers: BroadcastChannel | undefined;
  let leave: (() => void) | undefined;
  const openingOrder = lastObservedOrder;
  let observedOrder: string | null | undefined;
  let fence = readErasureFence();
  let stamp = revocationStamp();
  const admission = captureAdmission(stamp);

  function cancel() {
    active = false;
    pendingError = undefined;
    if (!lease) pending = undefined;
    latest = undefined;
    handle.finish();
    watch?.cancel();
    unlisten?.();
    peers?.close();
    peers = undefined;
    leave?.();
    identity.removeEventListener("abort", retire);
    external?.removeEventListener("abort", cancel);
  }

  function notify(callback: () => void) {
    try {
      callback();
    } catch (error) {
      cancel();
      queueMicrotask(() => {
        throw error;
      });
    }
  }

  function rememberOrder(snapshot: WatchSnapshot<T>) {
    delete order.missing;
    order.history = snapshot.history ?? null;
    order.revision = snapshot.revision;
    if (options.coverage) order.coverage = options.coverage(snapshot.value);
  }

  function publish(state: OfflineView<T>) {
    latest = state;
    if (!active) handle.finish(state);
    notify(() => options.onState(state));
  }

  function clear() {
    if (!active) return;
    pending = undefined;
    cancel();
    publish({ kind: "empty" });
  }

  // A read, save or generation check can finish after the refusal headers
  // erased its own lease. The refusal's receipt now arbitrates its diagnostic.
  function clearStaleLease() {
    if (!refused) clear();
  }

  function retire() {
    if (!active) return;
    if (external?.aborted) return cancel();
    clear();
    // This local failure is known even before the transport starts. It
    // neither exposes the provider's exception nor proves a server refusal.
    if (
      identity.reason === credentialsUnavailable &&
      handle.subscription.latest?.kind === "empty"
    ) {
      notify(() => options.onError?.(unavailableCredentialsError(), false));
    }
  }

  function storageError(error: unknown) {
    if (active) notify(() => options.onStorageError?.(error));
  }

  function sameLiveSession() {
    return stamp === revocationStamp() && fence === readErasureFence();
  }

  async function refresh() {
    if (!active || refused || !lease || writing || pending || awaitingReset) return;
    // A live view already fills this tab's download budget. Only a cached
    // view can benefit from wider coverage at the same revision.
    // Another poll may already know a newer revision while its payload
    // awaits delivery. Keep that lower bound even over a confirmed view.
    const projectionOrder = () =>
      latest?.kind === "confirmed" && !order.missing ? latest.snapshot : order;
    // A peer can save a newer view while the read is in flight. Check again
    // against our latest in-memory order before publishing the disk copy.
    await restore((entry) => {
      if (!entry || writing || pending || awaitingReset) return false;
      const { snapshot } = entry;
      const next = options.coverage
        ? { ...snapshot, coverage: options.coverage(snapshot.value) }
        : snapshot;
      return rules().newerInHistory(next, projectionOrder());
    }, projectionOrder());
  }

  async function recheck(matchingErasure = false, resumed = false) {
    // A targeted notice can retire a pending denial before its body arrives,
    // even when Web Storage cannot supply a stamp.
    if (refused && matchingErasure && revocationStamp() === undefined) return clear();
    await starting; // An earlier notice can arrive while a new generation is being acquired.
    if (!active || refused) return;
    // A pageshow alone reports no erasure. In a storage outage, the same
    // unchanged stamp that permits live delivery also permits this resume.
    const unchangedOnResume = () => resumed && stamp !== undefined && sameLiveSession();
    if (!lease && !sameLiveSession()) return clear();
    if (!lease && (!resumed || observedOrder === undefined)) {
      if (!unchangedOnResume()) clear();
      return;
    }
    try {
      const current = lease
        ? await store.current(lease)
        : await store.ifErasureCurrent(
            fence,
            () => {},
            stamp === undefined ? observedOrder : undefined,
          );
      if (!current) clearStaleLease();
      else if (resumed) await refresh();
    } catch (error) {
      if (refused) return;
      storageError(error);
      if (!unchangedOnResume()) clear();
    }
  }

  async function deliver(source: "disk" | "stream", effect: () => void) {
    let delay = 100;
    while (active && !refused) {
      let delivered = false;
      const publishIfActive = () => {
        if (!active || refused) return;
        if (!lease && !sameLiveSession()) return clear();
        delivered = true;
        effect();
      };
      if (!lease && observedOrder === undefined) {
        publishIfActive();
        return;
      }
      try {
        // Some admissions read IndexedDB but cannot claim a view. Check for
        // unpublished erasures there, or for every erase if Web Storage was blocked.
        const current = lease
          ? await store.ifCurrent(lease, publishIfActive)
          : await store.ifErasureCurrent(
              fence,
              publishIfActive,
              stamp === undefined ? observedOrder : undefined,
            );
        if (!current) clearStaleLease();
        return;
      } catch (error) {
        if (delay === 100) storageError(error);
        // A read transaction can abort after running the callback under its lock.
        // Retrying or falling back must never invoke that callback twice.
        if (delivered || !active || refused) return;
        // Never restore a disk result without its transactional generation check.
        if (source === "disk") {
          // A peer may already have retired receipts against a newer revision.
          // Wider coverage alone leaves the existing projection usable.
          const staleRoute =
            options.refreshOnProjection && order.missing && latest?.kind !== "empty";
          if (staleRoute || (!received && !latest)) publish({ kind: "empty" });
          return;
        }
        // While IndexedDB is unreachable, a live value can still be displayed
        // if no invalidation has occurred anywhere on this application origin.
        if (!sameLiveSession()) return clear();
        if (stamp !== undefined) {
          effect();
          return;
        }
        // Both stores are unavailable. Keep consuming the stream until the
        // database can verify the lease or the last observed erasure again.
        await new Promise((resolve) => setTimeout(resolve, delay));
        delay = Math.min(delay * 2, 2000);
      }
    }
  }

  // Two tabs may open before either has a saved principal. A later revision
  // in the same history can still belong to a different principal.
  function matchesSavedScope(value: T) {
    if (options.matchesScope?.(value) !== false) return true;
    streamEnded = true;
    void reportRefusal(pageScopeChanged, true);
    return false;
  }

  // A reset can arrive while either the rejected save or its recovery read
  // is in flight. It must clear the same revision bound as a later reset.
  function observeRejection(rejectedBy: ViewOrder) {
    rejectedOrder = rejectedBy;
    if (pending && rules().superseded(pending.snapshot, rejectedBy, resetBaseline))
      pending = undefined;
  }

  // A quiet stream may never emit again. Reopen only when the newer
  // revision's payload is missing, including after a failed delivery check.
  function catchUpMissingView() {
    const live = watch?.latest;
    if (active && !refused && order.missing && live && rules().newerInHistory(order, live)) {
      watch?.catchUp?.();
    }
  }

  async function restore(
    show: (entry?: StoredView<T>) => boolean = () => !received,
    newerThan?: ViewOrder,
    rejectedBy?: ViewOrder,
  ) {
    const displayed = latest;
    let entry: StoredView<T> | undefined;
    // The failed save already observed a newer lease. Even opening the
    // follow-up read can fail after a peer has discarded its receipts.
    let diskHistory = rejectedBy?.history;
    let diskRevision = rejectedBy?.revision;
    try {
      if (lease) {
        entry = await store.read<T>(
          lease,
          newerThan,
          (history, revision) => {
            diskHistory = history;
            diskRevision = revision;
          },
          options.parts,
          initial?.value,
        );
        if (entry && options.resumeFromCache && !options.resumeFromCache(entry.snapshot))
          entry = undefined;
      }
    } catch (error) {
      if (error instanceof StaleView) return clearStaleLease();
      entry = undefined;
      // The read-only transaction may already have returned the committed
      // lease order before its separate payload request failed.
      storageError(error);
    }
    if (!active || refused) return;
    if (rejectedBy && diskHistory && diskRevision !== undefined)
      observeRejection({ history: diskHistory, revision: diskRevision });
    // A disconnect only relabels the displayed snapshot. Overlapping polls
    // can also change the display, but revisions in one history still compare.
    const applicable =
      latest === displayed ||
      (displayed?.kind === "confirmed" &&
        latest?.kind === "cached" &&
        latest.snapshot === displayed.snapshot) ||
      (sameHistory(diskHistory, newerThan?.history) && sameHistory(diskHistory, order.history));
    if (diskHistory && (rejectedBy || (!writing && applicable)) && !pending && !awaitingReset) {
      // A failed reset can leave the last known history on disk. A different
      // history saved by a peer supersedes even a route we never saved.
      if (
        options.refreshOnProjection &&
        newerThan?.history &&
        !sameHistory(diskHistory, newerThan.history) &&
        !sameHistory(diskHistory, savedHistory)
      ) {
        // Keep the source bound until a reset arrives. The peer may have
        // retired receipts against the destination revision already.
        awaitingReset = order;
        savedHistory = diskHistory;
        order = { history: diskHistory, missing: true };
        if (diskRevision !== undefined) order.revision = diskRevision;
        rejectedOrder = undefined;
        resetBaseline = false;
        publish({ kind: "empty" });
        return;
      }
      // A peer may have persisted our reset at the same revision. Further
      // ordinary frames no longer need permission to change histories.
      savedHistory = diskHistory;
      if (sameHistory(diskHistory, order.history)) resetBaseline = false;
      // The lease outlives its payload. Keep its revision as a lower bound
      // even if the payload is gone or its delivery check fails.
      if (
        diskRevision !== undefined &&
        ((!received && !latest && !sameHistory(diskHistory, order.history)) ||
          rules().newerInHistory({ history: diskHistory, revision: diskRevision }, order))
      ) {
        order.history = diskHistory;
        order.revision = diskRevision;
        order.missing = true;
        if (!entry) catchUpMissingView();
        // A peer may have forgotten receipts covered by an evicted route.
        // Ordinary watches can retain the last value they already displayed.
        if (!entry && options.refreshOnProjection) {
          if (latest?.kind !== "empty") publish({ kind: "empty" });
          return;
        }
      }
    }
    if (!show(entry)) return;
    if (!entry) {
      // A failed refresh alone cannot discard an already known result.
      if (!latest) publish({ kind: "empty" });
      return;
    }
    const cached = entry;
    await deliver("disk", () => {
      if (!show(cached) || !canRestore(identity) || !active) return;
      if (matchesSavedScope(cached.snapshot.value)) {
        rejectedOrder = undefined;
        savedHistory = cached.snapshot.history;
        rememberOrder(cached.snapshot);
        // The adapter returns immutable rows. Keep cursor metadata private.
        if (options.resumeFromCache && !watch) initial = { ...cached.snapshot };
        publish({ kind: "cached", ...cached });
      }
    });
    catchUpMissingView();
  }

  async function flush() {
    writing = true;
    try {
      // Leaving a view stops callbacks immediately. A full value already
      // received can finish saving under its original identity and generation.
      while (!identity.aborted && !refused && pending) {
        const entry = pending;
        const source = baseline;
        pending = undefined;
        const reset = resetBaseline;
        resetBaseline = false;
        try {
          if (options.memory && (await store.mayHaveViews())) {
            // Complete the withdrawal before publishing a potentially narrower
            // field mask. This observer can continue under its own erasure.
            const receipt = await withScopeLock(scope, "exclusive", (locked) =>
              eraseSaved(false, locked, entry.snapshot),
            );
            if (receipt) {
              stamp = receipt.stamp;
              fence = receipt.fence;
              observedOrder = receipt.order;
              if (observedOrder !== undefined) lastObservedOrder = observedOrder;
            }
          }
          let rejectedBy: ViewOrder = {};
          if (
            lease &&
            !(await store.save(
              lease,
              entry,
              reset,
              options.coverage?.(entry.snapshot.value),
              (by) => {
                rejectedBy = by;
              },
              options.sameVersion,
              options.parts,
            ))
          ) {
            observeRejection(rejectedBy);
            // A rejected write can be the first indication of a partition
            // move or eviction. Apply the same lease checks as a journal poll
            // before displaying another route or allowing a late reset.
            if (active && !refused && !pending) {
              const rejected = options.refreshOnProjection ? entry.snapshot : undefined;
              await restore(() => !pending, rejected, rejectedBy);
            }
            continue;
          }
          if (lease) savedHistory = entry.snapshot.history;
        } catch (error) {
          resetBaseline ||= reset;
          if (error instanceof StaleView) return clearStaleLease();
          if (options.memory) {
            storageError(error);
            clear();
            return;
          }
          if (options.parts) {
            // A replacement may remove a field or key. A failed write must
            // not resurrect its predecessor at the next offline startup.
            await beginRefusal(false);
            storageError(error);
            cancel();
            return;
          }
          storageError(error);
          // A failed put cannot establish that the stream has caught up. A
          // later frame can itself prove it reached the peer's saved revision,
          // even if it arrived before the earlier save reported its rejection.
          if (
            rejectedOrder &&
            !reset &&
            (!rejectedOrder.history ||
              rejectedOrder.revision === undefined ||
              rules().superseded(entry.snapshot, rejectedOrder))
          )
            continue;
        }
        rejectedOrder = undefined;
        peers?.postMessage(null);
        await deliver("stream", () => {
          // Show progress within a live baseline, without reconfirming a result
          // from a superseded history or a connection that has since reset.
          if (baseline !== source) return;
          // A reset may have lost its save to a peer. Carry it even if the
          // stream caught up before the recovery read finished.
          const snapshot = unpublishedReset ? { ...entry.snapshot, reset: true } : entry.snapshot;
          unpublishedReset = false;
          publish({ kind: connected ? "confirmed" : "cached", ...entry, snapshot });
        });
      }
    } finally {
      writing = false;
      if (!active) pending = undefined;
    }
  }

  async function eraseSaved(
    wholeScope: boolean,
    locked: boolean,
    request?: WatchSnapshot<T> | "purge",
  ) {
    const notice = wholeScope ? { scope } : { scope, key };
    // Component teardown after displaying the refusal cannot undo the erase.
    const mark = await prepareErasure(scope, notice.key, locked);
    let receipt: ErasureReceipt | undefined;
    let announced = false;
    const beforeErase = (
      inTransaction: boolean,
      recordUnpublished?: () => string,
      order?: string,
    ) => {
      const published = mark(inTransaction);
      receipt = {
        // A reader without Web Storage cannot see even a normally published
        // erase. Its own receipt must check the sequence of all durable erasures.
        order: published === undefined ? (order ?? observedOrder) : undefined,
        stamp: published,
        fence: published === undefined && recordUnpublished ? recordUnpublished() : fence,
      };
      // The writer may close immediately after commit. Send any available
      // targeted notice while readers still serialize behind the erase.
      if (inTransaction && published === undefined) {
        announce(notice, recheck);
        announced = true;
      }
    };
    const replacement = request === "purge" ? undefined : request;
    const currentStamp = () =>
      !identity.aborted &&
      (!replacement || (active && !refused)) &&
      (receipt ? receipt.stamp : stamp) === revocationStamp();
    try {
      const removed = lease
        ? wholeScope
          ? await store.invalidateScope(scope, lease, beforeErase)
          : await store.invalidateView(lease, beforeErase)
        : await store.invalidateUnleased(
            scope,
            notice.key,
            currentStamp,
            beforeErase,
            {
              fence,
              ...(stamp === undefined &&
                (observedOrder !== undefined || request !== undefined) && {
                  order: observedOrder === undefined ? openingOrder : observedOrder,
                }),
            },
            replacement,
          );
      if (!removed) {
        if (request === "purge") throw new StaleView();
        return;
      }
      if (announced) return receipt;
    } catch (cause) {
      if (request) throw cause;
      storageError(cause);
    }
    announce(notice, recheck);
    return receipt;
  }

  function beginRefusal(wholeScope: boolean) {
    if (!erasing) {
      refused = true;
      pendingError = undefined;
      pending = undefined;
      erasing = withScopeLock(scope, "exclusive", (locked) => eraseSaved(wholeScope, locked));
      if (active) publish({ kind: "empty" });
    }
    return erasing;
  }

  async function reportRefusal(error: CallError<E>, wholeScope: boolean) {
    const completion = beginRefusal(wholeScope);
    watch?.cancel();
    const receipt = await completion;
    if (!active) return;
    await withScopeLock(scope, "shared", async (locked) => {
      // The detail body can arrive much later than the HTTP denial headers.
      // An unrelated erasure preserves delivery. A later logout of this
      // account, or a gap that prevents proving its identity, suppresses it.
      const checking = revocationStamp();
      let allowed = receipt !== undefined && receipt.stamp === checking;
      if (!allowed && locked && receipt?.stamp !== undefined) {
        const afterErase = captureAdmission(receipt.stamp);
        allowed =
          !!afterErase &&
          (await canAdmit(afterErase, scope, key)) &&
          checking === revocationStamp();
      }
      function finish(report: boolean) {
        if (!active) return;
        cancel();
        latest = { kind: "empty" };
        handle.finish(latest);
        if (report) notify(() => options.onError?.(error, false));
      }
      if (active && allowed && receipt && options.onError) {
        // Another tab can commit a logout without publishing a Web Storage
        // stamp. Check its durable fence while delivering the private body.
        try {
          await store.ifErasureCurrent(
            receipt.fence,
            () => finish(checking === revocationStamp()),
            receipt.order,
          );
        } catch (cause) {
          // A peer can commit a logout even when it cannot update Web Storage.
          // Keep the view empty if the database cannot verify the denial body.
          storageError(cause);
        }
      }
      finish(false);
    });
  }

  async function reportErrors() {
    reportingError = true;
    try {
      while (active && !refused && pendingError) {
        const event = pendingError;
        pendingError = undefined;
        if (!options.onError && (connected || latest?.kind !== "confirmed")) continue;
        // A server error can carry personal fields too. Check the same lease
        // before passing it on, even if a cross-tab notice has been delayed.
        await deliver("stream", () => {
          if (baseline !== event.baseline) return;
          const state = latest;
          if (!connected && state?.kind === "confirmed") publish({ ...state, kind: "cached" });
          if (active && !refused) notify(() => options.onError?.(event.error, event.reconnecting));
        });
      }
    } finally {
      reportingError = false;
    }
  }

  const observer: WatchOptions<T, E> = {
    onSnapshot(snapshot) {
      if (!active || refused || streamEnded) return;
      // Preserve the last accepted ordering even if the next put fails or
      // IndexedDB is disabled. A reset may still switch to another history.
      if (awaitingReset) {
        if (!snapshot.reset || rules().superseded(snapshot, awaitingReset)) return;
        // A reset identifies the new stream even when the frame itself
        // lags the peer. Allow subsequent frames to catch up.
        awaitingReset = undefined;
      }
      if (rules().superseded(snapshot, order)) {
        if (options.mode === "once") watch?.cancel();
        return;
      }
      rememberOrder(snapshot);
      received = true;
      // The reconnect's reset may have lagged the saved revision. Its
      // first usable frame must still retire writes from the old stream.
      if (snapshot.reset || !connected) baseline++;
      unpublishedReset ||= snapshot.reset;
      connected = true;
      // A coalesced reset still authorizes a history change for the next full value.
      resetBaseline ||= snapshot.reset;
      pending = { snapshot, confirmedAt: Date.now() };
      if (!writing) void flush();
      if (options.mode === "once") watch?.cancel();
    },
    onError(error, reconnecting) {
      if (!active || streamEnded) return;
      streamEnded = !reconnecting;
      const wholeScope =
        isWatchScopeChanged(error) ||
        error === pageScopeChanged ||
        (options.scopeChangeCode !== undefined &&
          error.kind === "business" &&
          error.code === options.scopeChangeCode);
      if (
        refused ||
        wholeScope ||
        error.kind === "authorization" ||
        error.status === 401 ||
        error.status === 403
      ) {
        streamEnded = true;
        void reportRefusal(error, wholeScope);
        return;
      }
      if (streamEnded) leave?.();
      connected = false;
      pendingError = { error, reconnecting, baseline };
      if (!reportingError) void reportErrors();
    },
  };

  function admissionChanged() {
    if (!active) return;
    clear();
    // An empty first visit normally keeps streaming. Tell the application
    // when it must instead reopen explicitly under the current identity.
    if (!identity.aborted && !external?.aborted && handle.subscription.latest?.kind === "empty") {
      notify(() =>
        options.onError?.(
          {
            kind: "authorization",
            code: "client_offline_view_changed",
            message:
              "The offline view changed while opening. Reopen it under the current identity.",
            execution: "not_started",
            retryable: false,
          },
          false,
        ),
      );
    }
  }

  // Paged routes need the saved principal and projections need their
  // cursor before connecting. Ordinary watches can race the payload read.
  const restoreFirst =
    options.matchesScope !== undefined ||
    options.scopeChangeCode !== undefined ||
    !!options.resumeFromCache;
  async function start() {
    if (options.memory) {
      if (options.mode === "cached") publish({ kind: "empty" });
      else connect();
      return;
    }
    await withScopeLock(scope, "shared", async (locked) => {
      if (!active) return;
      if (locked && admission) {
        if (!(await canAdmit(admission, scope, key))) return admissionChanged();
        if (!active) return;
      } else if (!sameLiveSession()) return admissionChanged();
      try {
        lease = await store.claim(scope, key, {
          fence,
          // A live reset can arrive before the first payload read completes.
          observeView(history, revision) {
            order = { history, revision, missing: true };
          },
          observeOrder(order: string | null) {
            observedOrder = order;
            lastObservedOrder = order;
            if (stamp === undefined && openingOrder !== order) throw new StaleView();
          },
        });
      } catch (error) {
        if (error instanceof StaleView) return admissionChanged();
        storageError(error);
      }
      // A coordinated erase of this scope cannot overtake the claim. An
      // uncoordinated erase may have created a new generation in the meantime.
      if (locked && admission && lease) {
        if (!stillCoordinated(admission)) admissionChanged();
      } else if (!sameLiveSession()) admissionChanged();
    });
    if (!active) return;
    if (options.mode === "cached") return restore();
    if (
      options.mode === "live" &&
      options.parts &&
      lease &&
      globalThis.navigator?.locks &&
      typeof BroadcastChannel !== "undefined"
    ) {
      // Share a transfer only after claiming the same durable generation.
      // Messages carry no data. A follower must read the authorized view
      // through the normal generation check, including during takeover.
      const id = `flower-view-${lease.generation}`;
      try {
        peers = new BroadcastChannel(id);
        const lifetime = new AbortController();
        const signal = lifetime.signal;
        leave = () => lifetime.abort();
        let owning = false;
        const newer = (entry?: StoredView<T>) =>
          !latest ||
          Boolean(
            entry &&
              (order.revision === undefined || rules().newerInHistory(entry.snapshot, order)),
          );
        let reading = false,
          again = false;
        const follow = async () => {
          again = true;
          if (reading) return;
          reading = true;
          while (again && !owning && active) {
            again = false;
            await restore((entry) => !owning && newer(entry));
          }
          reading = false;
        };
        peers.onmessage = follow;
        async function own(lock: Lock | null): Promise<void> {
          if (signal.aborted) return;
          if (!lock) {
            void follow();
            return navigator.locks.request(id, { signal }, own);
          }
          owning = true;
          await restore(newer);
          if (!active || signal.aborted) return;
          connect();
          if (!signal.aborted)
            await new Promise<void>((resolve) =>
              signal.addEventListener("abort", () => resolve(), { once: true }),
            );
          await erasing;
        }
        void navigator.locks.request(id, { ifAvailable: true }, own).catch(() => {
          if (!active || watch) return;
          peers?.close();
          peers = undefined;
          void restore().then(connect);
        });
        return;
      } catch {
        peers?.close();
        peers = undefined;
      }
    }
    if (restoreFirst) await restore();
    connect();
  }

  function connect() {
    if (!active || refused) return;
    watch = subscribe(
      observer,
      () => {
        // The HTTP status confirms denial before the typed error body is available.
        if (active && !streamEnded) beginRefusal(false);
      },
      (snapshot) => rules().newerInHistory(order, snapshot),
      initial,
      lease,
    );
    initial = undefined;
    if (!active) watch.cancel();
    else if (!refused && !restoreFirst) void restore();
  }

  const handle = subscriptionHandle<T>({
    get latest() {
      // Retiring one watch can call application code before sibling listeners run.
      if (external?.aborted || (identity.aborted && latest?.kind !== "empty")) return undefined;
      return latest;
    },
    savedView() {
      const displayed = latest;
      if (!lease || !displayed || displayed.kind === "empty") return;
      const { history, revision } = displayed.snapshot;
      if (!history || refused || !active) return;
      return {
        lease,
        history,
        revision,
        accepts: (value) =>
          active && !refused && latest === displayed && matchesSavedScope(value as T),
      };
    },
    async isSaved() {
      const displayed = latest;
      if (!lease || !displayed || displayed.kind === "empty") return false;
      const { history, revision } = displayed.snapshot;
      if (!history) return false;
      // Another tab can reset the saved history while this screen is offline.
      // A lease alone also survives eviction of the payload.
      const stored = await store.read<T>(lease);
      return (
        active &&
        !refused &&
        latest === displayed &&
        stored?.snapshot.history?.group === history.group &&
        stored.snapshot.history.incarnation === history.incarnation &&
        stored.snapshot.revision >= revision &&
        matchesSavedScope(stored.snapshot.value)
      );
    },
    cancel,
    async purge() {
      const removal = withScopeLock(scope, "exclusive", (locked) =>
        eraseSaved(false, locked, "purge"),
      );
      clear();
      await removal;
    },
  });

  if (identity.aborted || external?.aborted) cancel();
  else {
    unlisten = listen({
      scope,
      key,
      clear,
      ...(options.refreshOnProjection && { refresh }),
      recheck,
    });
    identity.addEventListener("abort", retire, { once: true });
    external?.addEventListener("abort", cancel, { once: true });
    starting = start();
  }
  return handle.subscription;
}
