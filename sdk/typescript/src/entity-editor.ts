import { type ActionQueue, type ActionSession, createActionQueue } from "./actions.js";
import { createClient, type Json } from "./client.js";
import type { Versioned } from "./json.js";

interface Queries {
  open_note: { args: { parcel: string }; result: Versioned<string> | null; errors: Json };
}
interface Mutations {
  save_note: { args: { parcel: string; note: string }; result: null; errors: Json };
}

/** Mount one editor per authenticated login and parcel. Abort synchronously on logout. */
export function mountParcelEditor(
  root: HTMLElement,
  options: { endpoint: URL; parcel: string; session: ActionSession; signal: AbortSignal },
) {
  const { endpoint, parcel, session, signal } = options;
  if (signal.aborted) return;
  root.replaceChildren();
  const destination = { endpoint, db: "sdk", module: "routes" };
  const editorContract = "parcel-editor-v1";
  const client = createClient<Queries, Mutations>({
    ...destination,
    credentials: () => (signal.aborted ? undefined : session.credentials),
  });
  let queue: ActionQueue<Mutations> | undefined;
  const form = document.createElement("form");
  const title = document.createElement("h1");
  title.textContent = `Parcel ${parcel}`;
  const label = document.createElement("label");
  label.textContent = "Delivery note";
  const input = document.createElement("textarea");
  label.append(input);
  const save = document.createElement("button");
  save.textContent = "Save";
  const reload = document.createElement("button");
  reload.textContent = "Reload current note";
  reload.type = "button";
  const status = document.createElement("output");
  const live = document.createElement("p");
  form.append(title, label, save, reload, status, live);
  root.append(form);
  const controller = new AbortController();
  const owner = controller.signal;
  let draft: Versioned<string> | undefined;
  let busy = false;
  let visibility = 0;
  let unsubscribe: (() => void) | undefined;
  function enable(enabled: boolean) {
    save.disabled = !enabled;
    input.disabled = !enabled;
  }
  enable(false);
  function deactivate() {
    controller.abort();
    unsubscribe?.();
    queue?.lock();
    queue = undefined;
    client.invalidateIdentity();
    draft = undefined;
    input.value = "";
  }
  function close() {
    deactivate();
    if (form.parentNode === root) root.replaceChildren();
  }
  function denied() {
    deactivate();
    if (!signal.aborted && form.parentNode === root) form.replaceChildren("Access denied.");
  }
  signal.addEventListener("abort", close, { once: true });
  function unavailable() {
    ++visibility;
    unsubscribe?.();
    unsubscribe = undefined;
    queue?.lock();
    queue = undefined;
    busy = false;
    draft = undefined;
    input.value = "";
    live.textContent = "";
    enable(false);
    reload.disabled = false;
    status.textContent = "Parcel unavailable.";
  }
  async function load() {
    if (busy || owner.aborted) return;
    const generation = ++visibility;
    unsubscribe?.();
    enable(false);
    reload.disabled = true;
    const result = await client.query("open_note", { parcel }, { signal: owner });
    if (owner.aborted || generation !== visibility) return;
    if (!result.ok) {
      if (result.error.kind === "authorization" || result.error.code === "ACCESS_DENIED")
        return denied();
      reload.disabled = false;
      status.textContent = draft
        ? "Could not reload. Your draft is still here."
        : "Connect to open the parcel.";
      return;
    }
    if (result.value === null) return unavailable();
    // Read a single indexed lane only after this login sees the row. A reopened
    // pending command retains its submitted draft and version across restarts.
    const reopening = !queue;
    if (!queue) {
      queue = createActionQueue<Mutations>({
        ...destination,
        contract: editorContract,
        journal: "parcel-notes",
        session: () => (signal.aborted ? undefined : session),
        signal,
      });
      // Read the original draft before this instance can deliver its command.
      queue.pause();
    }
    const active = await queue.head(parcel);
    if (owner.aborted || generation !== visibility) return;
    if (active) {
      const submitted =
        active.contract === editorContract && active.alias === "save_note" && active.argsJson
          ? JSON.parse(active.argsJson)
          : undefined;
      if (
        !active.expectedEntityVersion ||
        submitted?.parcel !== parcel ||
        typeof submitted.note !== "string"
      ) {
        input.value = "";
        draft = undefined;
        status.textContent = "An earlier command needs verification.";
        return;
      }
      draft = { value: submitted.note, version: active.expectedEntityVersion };
      input.value = draft.value;
      live.textContent =
        draft.version === result.value.version ? "" : "This parcel changed on the server.";
      watchAction(active.id);
    } else {
      reload.disabled = false;
      draft = result.value;
      input.value = draft.value;
      live.textContent = "";
      status.textContent = "Ready.";
      enable(true);
    }
    if (reopening) void queue.resume().catch(storageError);
  }
  function watchAction(id: string) {
    if (!queue) return;
    unsubscribe?.();
    busy = true;
    enable(false);
    reload.disabled = true;
    unsubscribe = queue.observe("save_note", id, (row) => {
      if (owner.aborted) return;
      if (!row) {
        draft = undefined;
        input.value = "";
        live.textContent = "";
        busy = false;
        reload.disabled = false;
        status.textContent = "Local command removed. Its outcome is unavailable.";
        return;
      }
      if (row.status === "cancelled" || row.status === "retired") {
        busy = false;
        reload.disabled = false;
        status.textContent =
          row.status === "cancelled"
            ? "Save cancelled. Reload to edit again."
            : "Save retired. Reload to edit again.";
        return;
      }
      if (row.reason === "access_denied") return denied();
      if (row.status === "confirmed" || row.status === "rejected") {
        busy = false;
        reload.disabled = false;
        status.textContent =
          row.status === "confirmed"
            ? "Saved. Reload to edit again."
            : row.reason === "stale_entity"
              ? "Conflict. Your draft is here. Reload to resolve."
              : "Save refused.";
      } else {
        status.textContent =
          row.certainty === "unknown"
            ? "Save outcome unknown. Keep the original command."
            : row.status === "blocked"
              ? "Save blocked. Verify the original command."
              : "Save queued.";
      }
    });
  }
  function storageError() {
    if (owner.aborted) return;
    if (!busy) {
      queue?.lock();
      queue = undefined;
      enable(false);
      reload.disabled = false;
    }
    status.textContent = "Cannot open the local command queue.";
  }
  reload.onclick = () => void load().catch(storageError);
  form.onsubmit = async (event) => {
    event.preventDefault();
    if (!draft || !queue || busy || save.disabled || owner.aborted) return;
    const generation = visibility;
    enable(false);
    busy = true;
    reload.disabled = true;
    try {
      const row = await queue.enqueue(
        "save_note",
        { parcel, note: input.value },
        {
          orderKey: parcel,
          expectedEntityVersion: draft.version,
        },
      );
      if (!owner.aborted && generation === visibility) watchAction(row.id);
    } catch {
      if (owner.aborted || generation !== visibility) return;
      busy = false;
      reload.disabled = false;
      status.textContent = "Could not confirm local queue storage. Reopen this form.";
    }
  };
  async function open() {
    await load().catch(storageError);
    if (owner.aborted) return;
    client.watch(
      "open_note",
      { parcel },
      {
        signal: owner,
        onSnapshot({ value }) {
          if (value === null) return unavailable();
          if (draft && value.version !== draft.version)
            live.textContent = "This parcel changed on the server.";
        },
        onError(error) {
          if (
            error.kind === "authorization" ||
            error.code === "ACCESS_DENIED" ||
            error.code === "watch_scope_changed" ||
            error.code === "client_identity_changed" ||
            error.code === "client_credentials_unavailable"
          )
            denied();
        },
      },
    );
  }
  void open().catch(storageError);
}
