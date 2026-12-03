import { type ActionSession, type ActionSnapshot, createActionQueue } from "./actions.js";
import { createClient } from "./client.js";
import type { Json } from "./json.js";
import type { OfflineSubscription } from "./offline-watch.js";

// Public subset of the routes guest. The pack test checks this signature against
// the generated manifest. A production app imports its own generated contract.
type Delivery = { parcel: string; intent: string; driver: string };
type Refusal = {
  code: "PARCEL_REASSIGNED" | "DRIVER_REQUIRED" | "DELIVERY_WRITE_FAILED";
  message: string;
  details?: Json;
};
export interface DeliveryMutations {
  mark_delivered: { args: { parcel: string; intent: string }; result: Delivery; errors: Refusal };
}
export interface DeliveryQueries {
  my_route: { args: Record<never, never>; result: string[]; errors: Json };
  delivery_proof: { args: { intent: string }; result: Delivery | null; errors: Json };
}

type Action = ActionSnapshot<"mark_delivered", Delivery, Refusal>;
const contract = "routes-delivery-v1";
export interface DeliveryScreenOptions {
  endpoint: string | URL;
  db: string;
  module: string;
  session: () => ActionSession | undefined;
  /** The sign-in flow aborts this signal before changing account or deployment. */
  signal: AbortSignal;
}

function element<K extends keyof HTMLElementTagNameMap>(tag: K, text = "") {
  const node = document.createElement(tag);
  node.textContent = text;
  return node;
}

/** Mount one account's route, local gestures and authorized reconciliation. */
export function mountDeliveryScreen(root: HTMLElement, options: DeliveryScreenOptions) {
  const { signal, db, module } = options;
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
  const updated = element("p");
  const actions = element("ul");
  const older = element("button", "Actions suivantes");
  const first = element("button", "Premières actions");
  const app = createClient<DeliveryQueries, DeliveryMutations>({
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
  let parcels: string[] = [];
  let page: Action[] = [];
  const heads = new Map<string, Action | undefined>();
  const stopHeads = new Map<string, () => void>();
  const recording = new Set<string>();
  let stop = () => {};
  let watch: OfflineSubscription<string[]> | undefined;
  function active() {
    if (state !== "open") return false;
    if (currentSession()) return true;
    close();
    return false;
  }
  function showError() {
    if (active()) notice.textContent = "Opération interrompue. Consultez le journal local.";
  }
  function parcelOf(row: Action) {
    if (row.contract !== contract || row.alias !== "mark_delivered" || !row.argsJson) return;
    const args = JSON.parse(row.argsJson) as { parcel?: unknown; intent?: unknown } | null;
    if (
      typeof args?.parcel === "string" &&
      typeof args.intent === "string" &&
      args.intent === row.intentId
    )
      return args.parcel;
  }
  function matchesGesture(
    value: Delivery | null,
    parcel: string,
    intent?: string,
  ): value is Delivery {
    return (
      !!value &&
      value.parcel === parcel &&
      value.intent === intent &&
      typeof value.driver === "string"
    );
  }
  function label(row: Action) {
    const parcel = parcelOf(row);
    if (parcel === undefined) return "À vérifier · action incompatible";
    if (row.status === "confirmed") {
      if (
        row.receipt?.state !== "confirmed" ||
        !matchesGesture(row.receipt.value, parcel, row.intentId)
      )
        return "À vérifier · reçu illisible";
      return row.proof ? "Livraison vérifiée" : "Livraison confirmée";
    }
    if (row.status === "rejected") {
      const code = row.receipt?.state === "rejected" ? row.receipt.refusal.code : row.reason;
      return code === "PARCEL_REASSIGNED" ? "Refusé · colis réaffecté" : `Refusé · ${code}`;
    }
    if (row.status === "retired") return "Classée sans livraison";
    if (row.status === "cancelled") return "Annulée sur cet appareil";
    if (row.status === "verify" || row.status === "blocked") return `À vérifier · ${row.reason}`;
    return row.status === "auth"
      ? "En attente de confirmation · reconnexion requise"
      : "En attente de confirmation";
  }
  async function checkProof(row: Action) {
    const parcel = parcelOf(row);
    if (!active() || !row.intentId || parcel === undefined) return;
    const result = await app.query("delivery_proof", { intent: row.intentId }, { signal });
    if (!active()) return;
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
    if (!matchesGesture(proof, parcel, row.intentId)) {
      notice.textContent = "Aucune preuve de livraison disponible pour ce geste.";
      return;
    }
    await queue.reconcile("mark_delivered", row.id, {
      actionId: row.id,
      state: "confirmed",
      value: proof,
      source: `routes.delivery_proof/${proof.intent}`,
    });
  }
  function observeParcel(parcel: string) {
    stopHeads.get(parcel)?.();
    heads.delete(parcel);
    stopHeads.set(
      parcel,
      queue.observeHead(parcel, (head) => {
        if (!active()) return;
        heads.set(parcel, head);
        render();
      }),
    );
  }
  function render() {
    route.replaceChildren(
      ...parcels.map((parcel) => {
        const li = element("li", `${parcel} `);
        const pending = heads.get(parcel);
        if (pending) li.append(element("span", label(pending)));
        else {
          const button = element("button", "Marquer livré");
          button.disabled = !heads.has(parcel) || recording.has(parcel);
          button.onclick = async () => {
            if (!active() || recording.has(parcel)) return;
            recording.add(parcel);
            button.disabled = true;
            const intent = crypto.randomUUID();
            try {
              await queue.enqueue(
                "mark_delivered",
                { parcel, intent },
                { intentId: intent, orderKey: parcel },
              );
              if (!active()) return;
              notice.textContent = `${parcel} · Geste enregistré sur cet appareil.`;
              // Read the committed head. Another tab may already have decided it.
              if (stopHeads.has(parcel)) observeParcel(parcel);
            } catch {
              showError();
            } finally {
              recording.delete(parcel);
              if (active()) render();
            }
          };
          li.append(button);
        }
        return li;
      }),
    );
    actions.replaceChildren(
      ...page.map((row) => {
        const li = element("li", `${parcelOf(row) ?? row.id} · ${label(row)} `);
        if (row.certainty === "unknown" && row.intentId && parcelOf(row) !== undefined) {
          const button = element("button", "Rechercher la preuve de livraison");
          button.onclick = () => void checkProof(row).catch(showError);
          li.append(button);
        }
        return li;
      }),
    );
  }
  function openPage(after?: number) {
    if (!active()) return;
    stop();
    stop = queue.observePage({ limit: 32, ...(after !== undefined && { after }) }, (result) => {
      if (!active()) return;
      page = result.items;
      older.disabled = result.next === undefined;
      older.onclick = () => openPage(result.next);
      first.disabled = after === undefined;
      render();
    });
  }
  function openRoute() {
    if (!active()) return;
    watch?.cancel();
    watch = app.watchOffline(
      "my_route",
      {},
      {
        scope,
        version: "routes-v1",
        signal,
        onState(view) {
          if (!active()) return;
          const value = view.kind === "empty" ? [] : view.snapshot.value;
          const valid = Array.isArray(value) && value.every((parcel) => typeof parcel === "string");
          parcels = valid ? value : [];
          for (const [parcel, stop] of stopHeads) {
            if (parcels.includes(parcel)) continue;
            stop();
            stopHeads.delete(parcel);
            heads.delete(parcel);
          }
          for (const parcel of parcels) {
            if (!stopHeads.has(parcel)) observeParcel(parcel);
          }
          updated.textContent = !valid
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
    queue.lock();
    app.invalidateIdentity();
    watch?.cancel();
    for (const stopHead of stopHeads.values()) stopHead();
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
    route,
    element("h2", "Mes actions"),
    actions,
    first,
    older,
    notice,
  );
  signal.addEventListener("abort", close, { once: true });
  first.onclick = () => openPage();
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
