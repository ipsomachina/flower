import { ActionJournalFull, actionLimits } from "./action-store.js";
import { type ActionSession, createActionQueue, type ListedAction } from "./actions.js";
import { createPagingClient } from "./client.js";
import type { Json } from "./json.js";
import { defaultOfflineModelBytes, loadOfflineModel, type OfflineModel } from "./offline-model.js";
import type { VersionedPage } from "./offline-pages.js";
import type { SavedViewSubscription } from "./offline-watch.js";

// Public subset of the routes guest. The pack test checks this signature against
// the generated manifest. A production app imports its own generated contract.
type Delivery = { parcel: string; intent: string; driver: string };
type DeliveryEvidence = Delivery & { assigned_here: boolean };
type Route = { driver: string; parcels: string[]; complete: boolean };
type RoutePage = Pick<Route, "driver" | "parcels"> & VersionedPage;
type PageArgs = { limit: number; after?: string | null; expected_driver?: string | null };
type Gesture = { parcel: string; intent: string; driver: string };
type Search = { prefix: string };
type RouteResult = { remaining: string[]; pending: string[]; complete: boolean };
type RouteModel = OfflineModel<Route, Gesture, Search, RouteResult>;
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
  /** Defaults to /sdk/route-model.wasm on the application origin. */
  model?: URL | WebAssembly.Module;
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

// Stops are independent in this model. A smaller Wasm budget should change
// the number of evaluations, never which stops a prefix can find.
function projectRoute(
  model: RouteModel,
  snapshot: Route,
  actions: Gesture[],
  query: Search,
): RouteResult {
  try {
    return model.evaluate({ snapshot, actions, query });
  } catch (error) {
    if (!(error instanceof RangeError) || snapshot.parcels.length < 2) throw error;
    const midpoint = Math.floor(snapshot.parcels.length / 2);
    const left = snapshot.parcels.slice(0, midpoint);
    const right = snapshot.parcels.slice(midpoint);
    const first = new Set(left);
    const a = projectRoute(
      model,
      { ...snapshot, parcels: left },
      actions.filter((action) => first.has(action.parcel)),
      query,
    );
    const b = projectRoute(
      model,
      { ...snapshot, parcels: right },
      actions.filter((action) => !first.has(action.parcel)),
      query,
    );
    const pending = new Set(a.pending.concat(b.pending));
    return {
      remaining: a.remaining.concat(b.remaining),
      pending: actions.map((action) => action.parcel).filter((id) => pending.has(id)),
      complete: a.complete && b.complete,
    };
  }
}

function element<K extends keyof HTMLElementTagNameMap>(tag: K, text = "") {
  const node = document.createElement(tag);
  node.textContent = text;
  return node;
}

/** Mount one account's route, local gestures and authorized reconciliation. */
export function mountDeliveryScreen(root: HTMLElement, options: DeliveryScreenOptions) {
  const { signal, db, module } = options;
  const {
    pageSize,
    journalPageSize,
    maxRouteBytes,
    maxModelBytes,
    pageTimeoutMs,
    retryDelayMs,
    maxRetryDelayMs,
  } = deliverySettings(options);
  const destination = { endpoint: String(options.endpoint), db, module };
  const readSession = options.session.bind(options);
  const session = readSession();
  if (!session || signal.aborted) throw new Error("Session requise");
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
  prefix.placeholder = "Filtrer les colis";
  prefix.setAttribute("aria-label", prefix.placeholder);
  let visible = pageSize;
  const more = element("button", "Afficher plus de colis");
  more.hidden = true;
  const syncing = element("output");
  const summary = element("output");
  summary.dataset.testid = "route-preview";
  const modelLifetime = new AbortController();
  let model: RouteModel | undefined;
  let modelFailed = false;
  const updated = element("p");
  const actions = element("ul");
  const older = element("button", "Actions suivantes");
  const first = element("button", "Premières actions");
  const app = createPagingClient<DeliveryQueries, DeliveryMutations>({
    ...destination,
    credentials: () => {
      const current = currentSession();
      if (!current) throw new Error("Session fermée");
      return current.credentials;
    },
  });
  const queue = createActionQueue<DeliveryMutations>({
    ...destination,
    signal,
    session: currentSession,
    contract,
    onError: () => {
      if (active()) notice.textContent = "Le journal local est indisponible.";
    },
  });
  let snapshot: Route | undefined;
  let incarnation: string | undefined;
  let group: string | undefined;
  let revision = 0n;
  // Keep the latest known assignment even if a more up-to-date tab clears its journal.
  const assignments = new Map<string, { at: bigint; assigned: boolean }>();
  let page: Action[] = [];
  let heads: ReadonlyMap<string, Action | undefined> = new Map();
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
    if (active()) notice.textContent = "Opération interrompue. Consultez le journal local.";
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
    if (!gesture) return "À vérifier · action incompatible";
    if (row.status === "retired") return "Classée sans livraison";
    if (row.status === "cancelled") return "Annulée sur cet appareil";
    if (row.status === "confirmed") {
      if (row.receipt?.state !== "confirmed" || !matchesGesture(row.receipt.value, gesture))
        return "À vérifier · reçu illisible";
      return row.proof ? "Livraison vérifiée" : "Livraison confirmée";
    }
    if (row.status === "rejected") {
      const code = row.receipt?.state === "rejected" ? row.receipt.refusal.code : row.reason;
      if (code === "DRIVER_CHANGED") return "Refusé · changement de livreur";
      return code === "PARCEL_REASSIGNED" ? "Refusé · colis réaffecté" : `Refusé · ${code}`;
    }
    if (row.status === "verify" || row.status === "blocked") return `À vérifier · ${row.reason}`;
    return row.status === "auth"
      ? "En attente de confirmation · reconnexion requise"
      : "En attente de confirmation";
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
      notice.textContent = "Reconnectez-vous pour vérifier la preuve de livraison.";
      return;
    }
    if (!result.ok || !result.readToken) {
      notice.textContent = "Impossible de vérifier la preuve de livraison auprès de Flower.";
      return;
    }
    // The query token names the history that actually evaluated the proof.
    // A replacement behind the same URL can contain the same business IDs.
    const history = BigInt(result.readToken.incarnation).toString(16).padStart(16, "0");
    if (!row.requestId?.startsWith(`f1:${history}:`)) {
      notice.textContent = "La preuve provient d’un autre historique Flower.";
      return;
    }
    const proof = result.value;
    if (!matchesGesture(proof, gesture) || typeof proof.assigned_here !== "boolean") {
      notice.textContent = "Aucune preuve de livraison disponible pour ce geste.";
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
    // the watch. Refresh even if the delivered stop has left the projection.
    if (
      active() &&
      snapshot?.driver === gesture.driver &&
      result.readToken.incarnation === incarnation &&
      result.readToken.group === group &&
      BigInt(result.readToken.revision) > revision
    )
      openRoute();
  }
  function observeRoute() {
    stopHeads?.();
    heads = new Map();
    // A peer may save the first route or a reassignment while this tab
    // has no credentials for a watch.
    stopHeads = queue.observeProjection(
      snapshot?.parcels ?? [],
      revision,
      (current, confirmed) => {
        if (!active() || !snapshot) return;
        heads = current;
        for (const row of confirmed) {
          const gesture = gestureOf(row);
          if (!gesture || gesture.driver !== snapshot.driver) continue;
          // A destination can accept the source's f1 key after a partition
          // move. Its receipt also supersedes the stale source route, but
          // only a saved destination route can release that receipt.
          if (!confirmedHere(row) && !(row.metadata?.readToken && sameHistory(row))) continue;
          const at = confirmedRevision(row);
          if (at <= (assignments.get(gesture.parcel)?.at ?? revision)) continue;
          // A receipt dates the delivery. A proof token dates the later lookup,
          // which can already see this parcel assigned back to the driver.
          const value = row.receipt?.state === "confirmed" ? row.receipt.value : undefined;
          const assigned =
            !!row.proofToken &&
            matchesGesture(value, gesture) &&
            "assigned_here" in value &&
            value.assigned_here === true;
          assignments.set(gesture.parcel, { at, assigned });
        }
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
  // Only the first outstanding gesture for each parcel can be previewed.
  // Read these independently of the visible page of the action journal.
  function preview(): string[] | undefined {
    prefix.disabled = !model || !snapshot || heads.size !== snapshot.parcels.length;
    if (!snapshot) {
      summary.textContent = "";
      return [];
    }
    const partial = snapshot.complete ? "" : " · Tournée partielle";
    if (heads.size !== snapshot.parcels.length) {
      summary.textContent = `Lecture du journal local…${partial}`;
      return;
    }
    const route = assignments.size
      ? {
          ...snapshot,
          parcels: snapshot.parcels.filter((parcel) => assignments.get(parcel)?.assigned !== false),
        }
      : snapshot;
    if (!model) {
      summary.textContent =
        (modelFailed ? "Aperçu hors ligne indisponible." : "Chargement de l’aperçu…") + partial;
      return route.parcels;
    }
    const outstanding: { sequence: number; gesture: Gesture }[] = [];
    for (const [parcel, row] of heads) {
      if (
        !row ||
        assignments.get(parcel)?.assigned === false ||
        row.status === "blocked" ||
        row.status === "verify"
      )
        continue;
      const gesture = gestureOf(row);
      if (gesture?.parcel !== parcel || gesture.driver !== snapshot.driver || !sameHistory(row))
        continue;
      outstanding.push({ sequence: row.sequence, gesture });
    }
    try {
      const result = projectRoute(
        model,
        route,
        outstanding.sort((a, b) => a.sequence - b.sequence).map(({ gesture }) => gesture),
        { prefix: prefix.value },
      );
      summary.textContent = `À livrer : ${result.remaining.length} · En attente : ${result.pending.length}${partial}`;
      return result.remaining.concat(result.pending);
    } catch {
      summary.textContent = `Aperçu indisponible. Tournée sans filtre.${partial}`;
      return route.parcels;
    }
  }

  function renderRoute() {
    const matches = preview();
    if (!matches) {
      // Keep the last projected list read-only until its replacement is
      // ready. A cold start must never expose unprojected saved stops.
      more.hidden = true;
      for (const button of route.querySelectorAll("button")) button.disabled = true;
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
            sameHistory(pending) ? label(pending) : "À vérifier · historique différent ou inconnu",
          ),
        );
      } else {
        const button = element("button", "Marquer livré");
        button.disabled = !incarnation || !heads.has(parcel) || recording.has(parcel);
        button.onclick = async () => {
          if (!active() || !incarnation || !snapshot || recording.has(parcel)) return;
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
            notice.textContent = `${parcel} · Geste enregistré sur cet appareil.`;
            // Read the committed head. Another tab may already have decided it.
            if (snapshot?.parcels.includes(parcel)) observeRoute();
          } catch (error) {
            if (active() && error instanceof ActionJournalFull)
              notice.textContent =
                "Journal plein. Effacez des actions terminées pour libérer de la place.";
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
          const button = element("button", "Réessayer la livraison");
          button.onclick = () => void queue.retry("mark_delivered", row.id).catch(showError);
          li.append(button);
        }
        if (
          row.status === "blocked" &&
          (row.certainty === "never-sent" || row.certainty === "not-executed")
        ) {
          const button = element("button", "Classer sans livraison");
          button.onclick = () => {
            const finish = row.certainty === "never-sent" ? queue.cancel : queue.retire;
            void finish("mark_delivered", row.id).catch(showError);
          };
          li.append(button);
        }
        if (row.certainty === "unknown") {
          const button = element("button", "Rechercher la preuve de livraison");
          button.onclick = () => void checkProof(row).catch(showError);
          li.append(button);
        }
        if (canForget(row)) {
          const button = element("button", "Effacer du journal");
          button.onclick = async () => {
            if (
              !active() ||
              !canForget(row) ||
              !globalThis.confirm(
                `Effacer cette action terminée pour ${gesture.parcel} du journal local ?`,
              )
            )
              return;
            try {
              if (row.status === "confirmed") {
                const saved = await watch?.isSaved();
                if (!active()) return;
                if (!saved || !canForget(row)) {
                  notice.textContent = "Actualisez la tournée avant d’effacer cette livraison.";
                  return;
                }
              }
              await queue.forget("mark_delivered", row.id);
              if (active()) notice.textContent = "Action effacée du journal local.";
            } catch {
              showError();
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
  function openRoute() {
    if (!active()) return;
    watch?.cancel();
    let expectedDriver = snapshot?.driver;
    watch = app.watchOfflinePages<"route_page", Route>(
      "route_page",
      () => ({ limit: pageSize, expected_driver: expectedDriver ?? null }),
      {
        scope,
        version: "route-model-v2",
        requireCredentials: true,
        scopeChangeCode: "DRIVER_CHANGED",
        refreshOnProjection: true,
        coverage: (value) => value?.parcels?.length,
        cacheArgs: {},
        pageTimeoutMs,
        retryDelayMs,
        maxRetryDelayMs,
        matchesScope(value) {
          if (typeof value?.driver !== "string" || !value.driver) return false;
          expectedDriver ??= value.driver;
          return value.driver === expectedDriver;
        },
        collect: (first, next) => collectRoute(first, next, pageSize, maxRouteBytes),
        onSyncing() {
          if (active()) syncing.textContent = "Synchronisation de la tournée en cours…";
        },
        onError(_, reconnecting) {
          if (active())
            syncing.textContent = reconnecting
              ? "Synchronisation interrompue. Nouvelle tentative…"
              : "Synchronisation interrompue.";
        },
        signal,
        onState(view) {
          if (!active()) return;
          const previousDriver = snapshot?.driver;
          snapshot = undefined;
          if (view.kind !== "empty") {
            const value = view.snapshot.value;
            if (view.kind === "confirmed") snapshot = value;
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
            assignments.clear();
            route.replaceChildren();
          } else {
            for (const [parcel, { at }] of assignments)
              if (at <= revision) assignments.delete(parcel);
          }
          incarnation = history?.incarnation;
          group = history?.group;
          observeRoute();
          updated.textContent =
            !snapshot && view.kind !== "empty"
              ? "Tournée illisible."
              : view.kind === "empty"
                ? "Aucune tournée enregistrée."
                : view.kind === "cached"
                  ? `Dernière tournée enregistrée · ${new Date(view.confirmedAt).toLocaleString()}`
                  : "Tournée confirmée par Flower";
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
    snapshot = undefined;
    assignments.clear();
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
    element("h2", "Ma tournée"),
    updated,
    syncing,
    prefix,
    summary,
    route,
    more,
    element("h2", "Mes actions"),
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
  void loadOfflineModel<Route, Gesture, Search, RouteResult>(
    options.model ?? new URL("/sdk/route-model.wasm", location.origin),
    { signal: modelLifetime.signal, maxBytes: maxModelBytes },
  ).then(
    (loaded) => {
      if (!active()) return;
      model = loaded;
      render();
    },
    () => {
      if (!active()) return;
      modelFailed = true;
      render();
    },
  );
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
