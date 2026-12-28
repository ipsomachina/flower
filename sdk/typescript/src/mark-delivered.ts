import { ActionJournalFull, actionLimits } from "./action-store.js";
import { type ActionSession, createActionQueue, type ListedAction } from "./actions.js";
import { createPagingClient } from "./client.js";
import type { Json } from "./json.js";
import { defaultOfflineModelBytes } from "./offline-model.js";
import type { VersionedPage } from "./offline-pages.js";
import type { SavedViewSubscription } from "./offline-watch.js";
import type {
  Gesture,
  Head,
  Projection,
  Receipt,
  Route,
  RouteProjector,
  RouteResult,
  Search,
} from "./route-projection.js";
import { defaultMaxWatchEventBytes } from "./sse.js";
import { loadRouteRuntime } from "./worker-model.js";

// Public subset of the routes guest. The pack test checks this signature against
// the generated manifest. A production app imports its own generated contract.
type Delivery = { parcel: string; intent: string; driver: string };
type DeliveryEvidence = Delivery & { assigned_here: boolean };
type RoutePage = Pick<Route, "driver" | "parcels"> & VersionedPage;
type SavedRoute = Route & { version?: string };
type PageArgs = { limit: number; after?: string | null; expected_driver?: string | null };
type Refusal = {
  code:
    | "INVALID_DELIVERY"
    | "PARCEL_REASSIGNED"
    | "DRIVER_REQUIRED"
    | "DRIVER_CHANGED"
    | "DELIVERY_WRITE_FAILED";
  message: string;
  details?: Json;
};
export interface DeliveryMutations {
  mark_delivered: { args: Gesture; result: Delivery; errors: Refusal };
}
export interface DeliveryQueries {
  my_route: { args: Record<never, never>; result: string[]; errors: Json };
  route_snapshot: { args: Record<never, never>; result: Route; errors: Json };
  route_page: { args: PageArgs; result: RoutePage; errors: Json };
  search_route: { args: Search; result: RouteResult; errors: Json };
  delivery_proof: { args: { intent: string }; result: Delivery | null; errors: Json };
  delivery_evidence: { args: { intent: string }; result: DeliveryEvidence | null; errors: Json };
}

type Action = ListedAction<DeliveryMutations>;
const contract = "routes-delivery-v2";

export const deliveryDefaults = Object.freeze({
  pageSize: actionLimits.page,
  journalPageSize: actionLimits.defaultPageSize,
  maxRouteBytes: defaultOfflineModelBytes,
  maxModelBytes: defaultOfflineModelBytes,
  maxWatchEventBytes: defaultMaxWatchEventBytes,
  pageTimeoutMs: 20_000,
  retryDelayMs: 250,
  maxRetryDelayMs: 5_000,
});

export type DeliverySettings = { [K in keyof typeof deliveryDefaults]: number };

export interface DeliveryScreenOptions extends Partial<DeliverySettings> {
  endpoint: string | URL;
  db: string;
  module: string;
  session: () => ActionSession | undefined;
  /** Request patches for the first page. Continuations still verify the complete route. */
  deltas?: boolean;
  /** Defaults to /sdk/route-model.wasm on the application origin. */
  model?: URL | WebAssembly.Module;
  /** Share live watches and automatic dispatch across tabs. */
  sharedWorker?: boolean | URL;
  /** The sign-in flow aborts this signal before changing account or deployment. */
  signal: AbortSignal;
}

function setting(name: keyof typeof deliveryDefaults, value: number | undefined, maximum: number) {
  const n = value === undefined ? deliveryDefaults[name] : value;
  if (!Number.isSafeInteger(n) || n < 1 || n > maximum)
    throw new RangeError(`${name} must be an integer from 1 to ${maximum}`);
  return n;
}

/** Resolve the application's settings before starting a queue or loading code. */
export function deliverySettings(options: Partial<DeliverySettings>): DeliverySettings {
  const maxRouteBytes = setting("maxRouteBytes", options.maxRouteBytes, Number.MAX_SAFE_INTEGER);
  if (maxRouteBytes < 2) throw new RangeError("maxRouteBytes must fit an empty JSON array");
  return {
    pageSize: setting("pageSize", options.pageSize, 10_000), // Flower index scan maximum
    journalPageSize: setting("journalPageSize", options.journalPageSize, actionLimits.entries),
    maxRouteBytes,
    maxModelBytes: setting("maxModelBytes", options.maxModelBytes, 0x7fff_ffff),
    maxWatchEventBytes: setting(
      "maxWatchEventBytes",
      options.maxWatchEventBytes,
      Number.MAX_SAFE_INTEGER,
    ),
    pageTimeoutMs: setting("pageTimeoutMs", options.pageTimeoutMs, 0x7fff_ffff),
    retryDelayMs: setting("retryDelayMs", options.retryDelayMs, 0x7fff_ffff),
    maxRetryDelayMs: setting("maxRetryDelayMs", options.maxRetryDelayMs, 0x7fff_ffff),
  };
}

// The same budget applies when reopening a route saved with different settings.
function routeBuffer(driver: string, maxBytes: number) {
  if (typeof driver !== "string" || !driver) throw new Error("Missing driver");
  const encoder = new TextEncoder();
  const parcels = new Set<string>();
  let bytes = 2; // JSON array brackets
  return {
    append(ids: string[]) {
      if (!Array.isArray(ids)) throw new Error("Missing stops");
      for (const id of ids) {
        if (typeof id !== "string" || !id || parcels.has(id)) throw new Error("Invalid stop");
        bytes += encoder.encode(JSON.stringify(id)).byteLength + (parcels.size ? 1 : 0);
        if (bytes > maxBytes) return false;
        parcels.add(id);
      }
      return true;
    },
    finish(complete: boolean) {
      return { driver, parcels: [...parcels], complete };
    },
  };
}

async function collectRoute(
  first: RoutePage,
  next: (args: PageArgs) => Promise<RoutePage>,
  limit: number,
  maxBytes: number,
): Promise<Route> {
  const route = routeBuffer(first.driver, maxBytes);
  const cursors = new Set<string>();
  let page = first;
  for (;;) {
    if (page.driver !== first.driver || page.parcels.length > limit)
      throw new Error("Invalid route page");
    if (!route.append(page.parcels)) return route.finish(false);
    const after = page.cursor;
    if (after === null) return route.finish(true);
    if (typeof after !== "string" || !after || !page.parcels.length || cursors.has(after))
      throw new Error("Invalid route cursor");
    cursors.add(after);
    page = await next({ limit, after, expected_driver: first.driver });
  }
}

function element<K extends keyof HTMLElementTagNameMap>(tag: K, text = "") {
  const node = document.createElement(tag);
  node.textContent = text;
  return node;
}

/** Mount one account's route, local gestures and authorized reconciliation. */
export function mountDeliveryScreen(root: HTMLElement, options: DeliveryScreenOptions) {
  const { signal, db, module, deltas = false } = options;
  const {
    pageSize,
    journalPageSize,
    maxRouteBytes,
    maxModelBytes,
    maxWatchEventBytes,
    pageTimeoutMs,
    retryDelayMs,
    maxRetryDelayMs,
  } = deliverySettings(options);
  const sharedWorker = options.sharedWorker ?? false;
  const destination = { endpoint: String(options.endpoint), db, module, sharedWorker };
  const readSession = options.session.bind(options);
  const session = readSession();
  if (!session || signal.aborted) throw new Error("Sign in to view your route");
  const scope = {
    account: session.account,
    ...(session.organization !== undefined && { organization: session.organization }),
  };
  let state: "open" | "logging-out" | "closed" = "open";
  function matchingSession() {
    if (signal.aborted) return undefined;
    try {
      const current = readSession();
      if (current?.account === scope.account && current.organization === scope.organization)
        return current;
    } catch {
      // An unavailable login cannot authorize this screen.
    }
    return undefined;
  }
  function currentSession() {
    return state === "open" ? matchingSession() : undefined;
  }
  const notice = element("output");
  const route = element("ul");
  const prefix = element("input");
  prefix.type = "search";
  prefix.placeholder = "Filter parcels";
  prefix.setAttribute("aria-label", prefix.placeholder);
  let visible = pageSize;
  const more = element("button", "Show more parcels");
  more.hidden = true;
  const syncing = element("output");
  const summary = element("output");
  summary.dataset.testid = "route-preview";
  const modelLifetime = new AbortController();
  const modelSource = options.model ?? new URL("/sdk/route-model.wasm", location.origin);
  let model: RouteProjector | undefined;
  let modelFailed = false;
  // An offline fetch can reject after the browser has already reported "online".
  let reconnects = 0;
  const updated = element("p");
  const actions = element("ul");
  const older = element("button", "Next page");
  const first = element("button", "First page");
  const app = createPagingClient<DeliveryQueries, DeliveryMutations>({
    ...destination,
    maxWatchEventBytes,
    credentials: () => {
      const current = currentSession();
      if (!current) throw new Error("Session ended");
      return current.credentials;
    },
  });
  const queue = createActionQueue<DeliveryMutations>({
    ...destination,
    signal,
    session: currentSession,
    contract,
    transitions: () => model?.transitions,
    onError: () => {
      if (active()) notice.textContent = "The local journal is unavailable.";
    },
  });
  let snapshot: Route | undefined;
  let incarnation: string | undefined;
  let group: string | undefined;
  let revision = 0n;
  // Keep the latest known assignment even if a more up-to-date tab clears its journal.
  let receipts: Receipt[] = [];
  let page: Action[] = [];
  let heads: ReadonlyMap<string, Action | undefined> = new Map();
  // Every watch reset and journal update installs a new heads map. Its
  // identity and the search text together identify one projection request.
  type ProjectionRequest = { heads: typeof heads; filter: string; reconnects: number };
  let projecting: ProjectionRequest | undefined;
  let projected: (ProjectionRequest & { matches: string[]; failed: boolean }) | undefined;
  let stopHeads: (() => void) | undefined;
  const recording = new Set<string>();
  let stop = () => {};
  let watch: SavedViewSubscription<Route> | undefined;
  function active() {
    if (state !== "open") return false;
    if (currentSession()) return true;
    close();
    return false;
  }
  function showError() {
    if (active()) notice.textContent = "Action interrupted. Check the local journal.";
  }
  function gestureOf(row: Action): Gesture | undefined {
    if (!row.compatible || row.alias !== "mark_delivered" || !row.argsJson) return;
    const args = JSON.parse(row.argsJson) as Partial<Gesture> | null;
    if (
      typeof args?.parcel !== "string" ||
      !args.parcel ||
      typeof args.intent !== "string" ||
      !args.intent ||
      args.intent !== row.intentId ||
      typeof args.driver !== "string" ||
      !args.driver
    )
      return;
    const { parcel, intent, driver } = args;
    return { parcel, intent, driver };
  }
  function matchesGesture(value: Delivery | null | undefined, gesture: Gesture): value is Delivery {
    return (
      !!value &&
      value.parcel === gesture.parcel &&
      value.intent === gesture.intent &&
      value.driver === gesture.driver
    );
  }
  function label(row: Action) {
    const gesture = gestureOf(row);
    if (!gesture) return "Needs review · incompatible action";
    if (row.status === "retired") return "Closed without delivery";
    if (row.status === "cancelled") return "Cancelled on this device";
    if (row.status === "confirmed") {
      if (row.receipt?.state !== "confirmed" || !matchesGesture(row.receipt.value, gesture))
        return "Needs review · unreadable receipt";
      return row.proof ? "Delivery verified" : "Delivery confirmed";
    }
    if (row.status === "rejected") {
      const code = row.receipt?.state === "rejected" ? row.receipt.refusal.code : row.reason;
      if (code === "DRIVER_CHANGED") return "Rejected · driver changed";
      return code === "PARCEL_REASSIGNED" ? "Rejected · parcel reassigned" : `Rejected · ${code}`;
    }
    if (row.status === "verify" || row.status === "blocked") return `Needs review · ${row.reason}`;
    return row.status === "auth"
      ? "Awaiting confirmation · sign in again"
      : "Awaiting confirmation";
  }
  async function checkProof(row: Action) {
    const gesture = gestureOf(row);
    if (!active() || !gesture) return;
    notice.textContent = "";
    const result = await app.queryWithCredentials(
      "delivery_evidence",
      { intent: gesture.intent },
      signal,
    );
    if (!active()) return;
    if (!result.ok && result.error.code === "client_credentials_unavailable") {
      notice.textContent = "Sign in again to check proof of delivery.";
      return;
    }
    if (!result.ok || !result.readToken) {
      notice.textContent = "Could not verify proof of delivery with Flower.";
      return;
    }
    // The query token names the history that actually evaluated the proof.
    // A replacement behind the same URL can contain the same business IDs.
    const history = BigInt(result.readToken.incarnation).toString(16).padStart(16, "0");
    if (!row.requestId?.startsWith(`f1:${history}:`)) {
      notice.textContent = "The proof comes from a different Flower database history.";
      return;
    }
    const proof = result.value;
    if (!matchesGesture(proof, gesture) || typeof proof.assigned_here !== "boolean") {
      notice.textContent = "No proof of delivery is available for this action.";
      return;
    }
    await queue.reconcile("mark_delivered", row.id, {
      actionId: row.id,
      state: "confirmed",
      value: proof,
      readToken: result.readToken,
      source: `routes.delivery_evidence/${proof.intent}`,
    });
    // An unrelated write can advance the proof's revision without waking
    // the watch. Replaying a peer's latest snapshot would leave the proof
    // ahead of the saved route even after reopening the watch.
    if (
      active() &&
      snapshot?.driver === gesture.driver &&
      result.readToken.incarnation === incarnation &&
      result.readToken.group === group &&
      BigInt(result.readToken.revision) > revision
    )
      openRoute({ fresh: true });
  }
  function observeRoute() {
    stopHeads?.();
    heads = new Map();
    projected = undefined;
    // A peer may save the first route or a reassignment while this tab
    // has no credentials for a watch.
    stopHeads = queue.observeProjection(
      snapshot?.parcels ?? [],
      revision,
      (current, confirmed) => {
        if (!active() || !snapshot) return;
        heads = current;
        const updates: Receipt[] = [];
        for (const row of confirmed) {
          const gesture = gestureOf(row);
          if (!gesture || gesture.driver !== snapshot.driver) continue;
          // A destination can accept the source's f1 key after a partition
          // move. Its receipt also supersedes the stale source route, but
          // only a saved destination route can release that receipt.
          if (!confirmedHere(row) && !(row.metadata?.readToken && sameHistory(row))) continue;
          // A receipt dates the delivery. A proof token dates the later lookup,
          // which can already see this parcel assigned back to the driver.
          const value = row.receipt?.state === "confirmed" ? row.receipt.value : undefined;
          const assigned =
            !!row.proofToken &&
            matchesGesture(value, gesture) &&
            "assigned_here" in value &&
            value.assigned_here === true;
          updates.push({
            parcel: gesture.parcel,
            at: confirmedRevision(row).toString(),
            ...(assigned && { assigned_here: true }),
          });
        }
        // Each observation includes every newer confirmation. Avoid charging
        // the Wasm budget for duplicate receipts or ones the route has passed.
        receipts = [...latestReceipts(receipts.concat(updates)).values()];
        render();
      },
      pageSize,
    );
  }
  function confirmedRevision(row: Action): bigint {
    return row.proofToken ? BigInt(row.proofToken.revision) : (row.metadata?.revision ?? 0n);
  }
  function confirmedHere(row: Action) {
    const token = row.proofToken ?? row.metadata?.readToken;
    return token
      ? token.database === db && token.incarnation === incarnation && token.group === group
      : sameHistory(row);
  }
  function canForget(row: Action) {
    if (row.status !== "confirmed")
      return row.status === "rejected" || row.status === "cancelled" || row.status === "retired";
    // A disconnected tab may still show the previous history. Its revision
    // cannot establish that the current history has caught up.
    return snapshot && incarnation && confirmedHere(row) && confirmedRevision(row) <= revision;
  }
  function sameHistory(row: Action): boolean {
    if (!incarnation) return false;
    if (row.expectedIncarnation !== undefined && row.expectedIncarnation !== incarnation)
      return false;
    if (!row.requestId) return row.expectedIncarnation === incarnation;
    return row.requestId.startsWith(`f1:${BigInt(incarnation).toString(16).padStart(16, "0")}:`);
  }
  function latestReceipts(rows: Receipt[]) {
    const latest = new Map<string, Receipt>();
    for (const receipt of rows) {
      const previous = latest.get(receipt.parcel);
      if (BigInt(receipt.at) > (previous ? BigInt(previous.at) : revision))
        latest.set(receipt.parcel, receipt);
    }
    return latest;
  }
  // Keep the unfiltered route usable during Wasm startup or a model outage.
  // Never offer a previously delivered stop just because its preview failed.
  function unfiltered(route: Route) {
    const latest = latestReceipts(receipts);
    return route.parcels.filter((id) => !latest.has(id) || latest.get(id)?.assigned_here);
  }

  function remember(request: ProjectionRequest, current: Route, result?: Projection) {
    const partial = current.complete ? "" : " · Partial route";
    let matches: string[];
    if (result) {
      // Another lagging update can bring a stop back before the watch
      // reaches its delivery. Retain its evidence outside the model input.
      receipts = result.receipts.concat(
        receipts.filter(({ parcel }) => !request.heads.has(parcel)),
      );
      summary.textContent = `${result.remaining.length} to deliver · ${result.pending.length} pending${partial}`;
      matches = result.remaining.concat(result.pending);
    } else {
      summary.textContent = `Preview unavailable. Showing the unfiltered route.${partial}`;
      matches = unfiltered(current);
    }
    projected = { ...request, matches, failed: !result };
    return matches;
  }

  function finish(request: ProjectionRequest, result?: Projection) {
    if (projecting !== request || !active()) return;
    projecting = undefined;
    if (
      snapshot &&
      request.heads === heads &&
      request.filter === prefix.value &&
      (result || request.reconnects === reconnects)
    )
      remember(request, snapshot, result);
    // At most one request in flight. If a newer journal, route or prefix
    // superseded this one, evaluate just the most recent combination.
    renderRoute();
  }
  // Only the first outstanding gesture for each parcel can be previewed.
  // Read these independently of the visible page of the action journal.
  function preview(): string[] | undefined {
    // Disabling a focused search loses keystrokes on every route refresh.
    // Keep accepting text while the journal read holds back the results.
    prefix.disabled = !model || !snapshot;
    if (!snapshot) {
      summary.textContent = "";
      return [];
    }
    const partial = snapshot.complete ? "" : " · Partial route";
    if (heads.size !== snapshot.parcels.length) {
      summary.textContent = `Reading the local journal…${partial}`;
      return;
    }
    if (!model) {
      summary.textContent =
        (modelFailed ? "Offline preview unavailable." : "Loading preview…") + partial;
      return unfiltered(snapshot);
    }
    if (projected?.heads === heads && projected.filter === prefix.value) return projected.matches;
    projected = undefined;
    summary.textContent = `Calculating preview…${partial}`;
    if (projecting) return;
    const request = { heads, filter: prefix.value, reconnects };
    const outstanding: (Head & { sequence: number })[] = [];
    for (const [parcel, row] of heads) {
      if (!row || !sameHistory(row)) continue;
      const gesture = gestureOf(row);
      if (gesture?.parcel !== parcel) continue;
      outstanding.push({ sequence: row.sequence, status: row.status, gesture });
    }
    try {
      const result = model.project(snapshot, request.filter, {
        revision: revision.toString(),
        heads: outstanding
          .sort((a, b) => a.sequence - b.sequence)
          .map(({ gesture, status }) => ({ gesture, status })),
        receipts: receipts.filter(({ parcel }) => heads.has(parcel)),
      });
      if ("then" in result) {
        projecting = request;
        void result.then(
          (projection) => finish(request, projection),
          () => finish(request),
        );
        return;
      }
      return remember(request, snapshot, result);
    } catch {
      return remember(request, snapshot);
    }
  }

  function renderRoute() {
    const matches = preview();
    if (!matches) {
      // Keep the last complete route readable until its replacement is
      // ready. No stop on that list can accept another delivery meanwhile.
      more.hidden = true;
      for (const button of route.querySelectorAll("button")) {
        button.disabled = true;
        button.remove();
      }
      return;
    }
    more.hidden = matches.length <= visible;
    const list = document.createDocumentFragment();
    for (const parcel of matches.slice(0, visible)) {
      const li = element("li", `${parcel} `);
      const pending = heads.get(parcel);
      if (pending) {
        li.append(
          element(
            "span",
            sameHistory(pending)
              ? label(pending)
              : "Needs review · different or unknown database history",
          ),
        );
      } else {
        const button = element("button", "Mark delivered");
        button.disabled = !incarnation || !heads.has(parcel) || recording.has(parcel);
        button.onclick = async () => {
          if (
            !active() ||
            !incarnation ||
            !snapshot ||
            !route.contains(button) ||
            recording.has(parcel)
          )
            return;
          recording.add(parcel);
          button.disabled = true;
          const intent = crypto.randomUUID();
          try {
            await queue.enqueue(
              "mark_delivered",
              { parcel, intent, driver: snapshot.driver },
              { intentId: intent, orderKey: parcel, expectedIncarnation: incarnation },
            );
            if (!active()) return;
            notice.textContent = `${parcel} · Saved on this device.`;
            // Read the committed head. Another tab may already have decided it.
            if (snapshot?.parcels.includes(parcel)) observeRoute();
          } catch (error) {
            if (active() && error instanceof ActionJournalFull)
              notice.textContent = "Journal full. Remove completed actions to free up space.";
            else showError();
          } finally {
            recording.delete(parcel);
            if (active()) render();
          }
        };
        li.append(button);
      }
      list.append(li);
    }
    route.replaceChildren(list);
  }
  function render() {
    renderRoute();
    actions.replaceChildren(
      ...page.map((row) => {
        const gesture = gestureOf(row);
        const li = element("li", `${gesture?.parcel ?? row.id} · ${label(row)} `);
        if (!gesture) return li;
        if (row.status === "blocked" && row.reason === "attempt_budget_exhausted") {
          const button = element("button", "Retry delivery");
          button.onclick = () => void queue.retry("mark_delivered", row.id).catch(showError);
          li.append(button);
        }
        if (
          row.status === "blocked" &&
          (row.certainty === "never-sent" || row.certainty === "not-executed")
        ) {
          const button = element("button", "Close without delivery");
          button.onclick = () => {
            const finish = row.certainty === "never-sent" ? queue.cancel : queue.retire;
            void finish("mark_delivered", row.id).catch(showError);
          };
          li.append(button);
        }
        if (row.certainty === "unknown") {
          const button = element("button", "Check proof of delivery");
          button.onclick = () => void checkProof(row).catch(showError);
          li.append(button);
        }
        if (canForget(row)) {
          const button = element("button", "Remove from journal");
          button.onclick = async () => {
            if (
              !active() ||
              !canForget(row) ||
              !globalThis.confirm(
                `Remove the completed action for ${gesture.parcel} from the local journal?`,
              )
            )
              return;
            try {
              const saved = row.status === "confirmed" && watch ? { coveredBy: watch } : undefined;
              if (row.status === "confirmed" && (!saved || !canForget(row))) {
                notice.textContent = "Refresh the route before removing this delivery.";
                return;
              }
              await queue.forget("mark_delivered", row.id, saved);
              if (active()) notice.textContent = "Action removed from the local journal.";
            } catch (error) {
              if (active() && error instanceof Error && error.message === "action_cannot_forget")
                notice.textContent = "Refresh the route before removing this delivery.";
              else showError();
            }
          };
          li.append(button);
        }
        return li;
      }),
    );
  }
  function openPage(after?: number) {
    if (!active()) return;
    stop();
    stop = queue.observePage(
      { limit: journalPageSize, ...(after !== undefined && { after }) },
      (result) => {
        if (!active()) return;
        page = result.items;
        older.disabled = result.next === undefined;
        older.onclick = () => openPage(result.next);
        first.disabled = after === undefined;
        render();
      },
    );
  }
  function openRoute({ fresh = false } = {}) {
    if (!active()) return;
    watch?.cancel();
    let expectedDriver = snapshot?.driver;
    watch = app.watchOfflinePages<"route_page", SavedRoute>(
      "route_page",
      () => ({ limit: pageSize, expected_driver: expectedDriver ?? null }),
      {
        scope,
        version: "route-model-v2",
        deltas,
        requireCredentials: true,
        fresh,
        scopeChangeCode: "DRIVER_CHANGED",
        refreshOnProjection: true,
        transitions: () => model?.transitions,
        coverage: (value) => value?.parcels?.length,
        sameVersion: (saved, next) =>
          saved?.driver === next.driver &&
          !!next.version &&
          saved.version === next.version &&
          !next.complete &&
          typeof saved.complete === "boolean" &&
          Array.isArray(saved.parcels) &&
          next.parcels.every((id, i) => saved.parcels[i] === id),
        cacheArgs: {},
        pageTimeoutMs,
        retryDelayMs,
        maxRetryDelayMs,
        matchesScope(value) {
          if (typeof value?.driver !== "string" || !value.driver) return false;
          expectedDriver ??= value.driver;
          return value.driver === expectedDriver;
        },
        collect: async (first, next) => ({
          ...(await collectRoute(first, next, pageSize, maxRouteBytes)),
          version: first.version,
        }),
        onSyncing() {
          if (active()) syncing.textContent = "Syncing route…";
        },
        onError(_, reconnecting) {
          if (active())
            syncing.textContent = reconnecting
              ? "Sync interrupted. Retrying…"
              : "Sync interrupted.";
        },
        signal,
        onState(view) {
          if (!active()) return;
          const previousDriver = snapshot?.driver;
          snapshot = undefined;
          if (view.kind !== "empty") {
            const value = view.snapshot.value;
            // The version belongs to the saved view, outside the Wasm model's schema.
            if (view.kind === "confirmed")
              snapshot = { driver: value.driver, parcels: value.parcels, complete: value.complete };
            else if (typeof value?.complete === "boolean") {
              try {
                const cached = routeBuffer(value.driver, maxRouteBytes);
                snapshot = cached.finish(cached.append(value.parcels) && value.complete);
              } catch {
                // Unreadable IndexedDB values must never enable a new delivery.
              }
            }
          }
          if (view.kind !== "cached") syncing.textContent = "";
          const history = view.kind === "empty" ? undefined : view.snapshot.history;
          revision = view.kind === "empty" ? 0n : view.snapshot.revision;
          if (
            previousDriver !== snapshot?.driver ||
            history?.incarnation !== incarnation ||
            history?.group !== group
          ) {
            projecting = undefined;
            model?.clear();
            receipts = [];
            route.replaceChildren();
          }
          incarnation = history?.incarnation;
          group = history?.group;
          observeRoute();
          updated.textContent =
            !snapshot && view.kind !== "empty"
              ? "Could not read the route."
              : view.kind === "empty"
                ? "No saved route."
                : view.kind === "cached"
                  ? `Last saved route · ${new Date(view.confirmedAt).toLocaleString()}`
                  : "Route confirmed by Flower";
          render();
        },
        onStorageError: showError,
      },
    );
  }
  function detach(next: "logging-out" | "closed") {
    const wasOpen = state === "open";
    state = next;
    if (!wasOpen) return;
    modelLifetime.abort();
    model = undefined;
    projecting = undefined;
    projected = undefined;
    snapshot = undefined;
    receipts = [];
    heads = new Map();
    page = [];
    queue.lock();
    app.invalidateIdentity();
    watch?.cancel();
    stopHeads?.();
    stopHeads = undefined;
    stop();
    if (route.parentNode === root) root.replaceChildren();
    signal.removeEventListener("abort", close);
  }
  function close() {
    detach("closed");
  }
  let loggingOut: Promise<void> | undefined;
  root.replaceChildren(
    element("h2", "My route"),
    updated,
    syncing,
    prefix,
    summary,
    route,
    more,
    element("h2", "My actions"),
    actions,
    first,
    older,
    notice,
  );
  signal.addEventListener("abort", close, { once: true });
  first.onclick = () => openPage();
  more.onclick = () => {
    if (!active()) return;
    visible += pageSize;
    render();
  };
  prefix.oninput = () => {
    visible = pageSize;
    if (active()) render();
  };
  async function loadModel() {
    modelFailed = false;
    const started = reconnects;
    try {
      const loaded = await loadRouteRuntime(modelSource, {
        signal: modelLifetime.signal,
        maxBytes: maxModelBytes,
        sharedWorker,
      });
      if (!active()) return;
      model = loaded;
    } catch {
      if (!active()) return;
      if (started !== reconnects) return void loadModel();
      modelFailed = true;
    }
    render();
  }
  function retryPreview() {
    if (!active()) return;
    reconnects++;
    if (modelFailed) {
      void loadModel();
    } else if (projected?.failed) {
      // The worker may have disconnected while its local fallback was offline.
      // Retry the same search even if the cached route and journal haven't changed.
      projected = undefined;
      renderRoute();
    }
  }
  window.addEventListener("online", retryPreview, { signal: modelLifetime.signal });
  void loadModel();
  try {
    openPage();
    openRoute();
  } catch (error) {
    close();
    throw error;
  }
  return {
    close,
    async credentialsChanged() {
      if (!active()) return;
      openRoute();
      await queue.credentialsChanged();
    },
    async logout() {
      if (loggingOut) return loggingOut;
      if (state === "closed" || !matchingSession()) {
        close();
        return;
      }
      detach("logging-out");
      loggingOut = app.invalidateOfflineScope(scope);
      try {
        await loggingOut;
        close();
      } finally {
        loggingOut = undefined;
      }
    },
  };
}
