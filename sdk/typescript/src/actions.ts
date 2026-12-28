// Optional entry point. The ordinary client never imports the journal or starts a worker.
import {
  type ActionDecision,
  actionBody,
  classifyReply,
  decodeRetryIdentity,
  intentDigest,
  networkFailure,
  type RetryIdentity,
  retryIdentityRegressed,
  scopedKey,
  usableIdentity,
} from "./action-protocol.js";
import {
  type ActionGate,
  type ActionPageOptions,
  actionLimits,
  actionStore,
  type Projection,
  type StoredAction,
} from "./action-store.js";
import type { Alias, Args, Contract } from "./client.js";
import { dispatchCoordinator, type SharedWorkerOption } from "./coordinator.js";
import { normalizeEndpoint } from "./endpoint.js";
import {
  checkedEntityVersion,
  checkPreparedGuards,
  type EntityVersion,
  encodeExpectedRevision,
  freezeArgs,
  type Json,
  serialize,
  snapshotCredentials,
} from "./json.js";
import { refreshProjectedViews } from "./offline-invalidation.js";
import { type OfflineScope, scopeKey } from "./offline-key.js";
import { defaultTransitions, type OfflineTransitions } from "./offline-transitions.js";
import { captureSavedView, type OfflineSubscription } from "./offline-watch.js";
import {
  type CallMetadata,
  decimalCounter,
  httpInfo,
  type ReadToken,
  readToken,
  responseBytes,
  unsupportedProtocol,
} from "./protocol.js";

export interface ActionSession extends OfflineScope {
  /** Omit or set to null while signed in locally but unable to authenticate with Flower. */
  credentials?: Json;
}

export interface ActionQueueOptions<M extends Contract<M>> {
  endpoint: string | URL;
  db: string;
  module: string;
  contract: string;
  /** Stable local journal name for independent workers in one account and deployment. */
  journal?: string;
  /** Return one coherent account, tenant and credential snapshot synchronously. */
  session(): ActionSession | undefined;
  /** Abort synchronously on logout, deployment or account switch. */
  signal?: AbortSignal;
  fetch?: typeof globalThis.fetch;
  /** Coordinate automatic dispatch for this scope and contract across tabs. */
  sharedWorker?: SharedWorkerOption;
  transitions?: () => OfflineTransitions | undefined;
  onError?(code: "action_storage_unavailable" | "action_observer_failed"): void;
  decoders?: { [K in keyof M]?: (value: unknown) => M[K]["result"] };
}

export interface EnqueueOptions {
  intentId?: string;
  orderKey?: string;
  expectedRevision?: bigint;
  /** Decimal incarnation of the watch that supplied the data for this action. */
  expectedIncarnation?: string;
  expectedEntityVersion?: EntityVersion;
}

type DeclaredCode<E> = E extends { code: infer Code extends string } ? Code : string;
export interface ActionRefusal<E> {
  code: string;
  message: string;
  details?: Json;
  declared(...codes: DeclaredCode<E>[]): E | undefined;
}

export type ActionReceipt<T, E> = {
  reason: string;
  metadata?: CallMetadata;
} & ({ state: "confirmed"; value: T } | { state: "rejected"; refusal: ActionRefusal<E> });

interface ActionFields<K extends string> {
  readonly id: string;
  readonly intentId?: string;
  readonly alias: K;
  readonly contract: string;
  readonly argsJson?: string;
  readonly requestId?: string;
  readonly expectedRevision?: bigint;
  readonly expectedIncarnation?: string;
  readonly expectedEntityVersion?: EntityVersion;
  readonly generation: number;
  readonly sequence: number;
  readonly status: StoredAction["status"];
  readonly certainty: StoredAction["certainty"];
  readonly reason: string;
  readonly attempts: number;
  readonly nextAt?: number;
  readonly proof?: string;
  /** Position of the query that established a confirmed business effect. */
  readonly proofToken?: ReadToken;
  readonly metadata?: CallMetadata;
}
interface IncompatibleAction<K extends string = string> extends ActionFields<K> {
  readonly compatible: false;
  readonly receipt?: never;
}
interface CurrentAction<K extends string, T, E> extends ActionFields<K> {
  readonly compatible: true;
  readonly receipt?: ActionReceipt<T, E>;
}
export type ActionSnapshot<K extends string, T, E> = CurrentAction<K, T, E> | IncompatibleAction<K>;
type Snapshot<M extends Contract<M>, K extends Alias<M>> = ActionSnapshot<
  K,
  M[K]["result"],
  M[K]["errors"]
>;
/** Journal reads include rows from other contracts and unreadable envelopes.
 * Check compatible before using the alias to select a mutation handler. */
export type ListedAction<M extends Contract<M>> =
  { [K in Alias<M>]: Snapshot<M, K> }[Alias<M>] | IncompatibleAction;

export type { ActionPageOptions } from "./action-store.js";

interface ActionPage<M extends Contract<M>> {
  items: ListedAction<M>[];
  next?: number;
}

export type ActionEvidence<T, E> = { actionId: string; source: string } & (
  | { state: "confirmed"; value: T; readToken?: ReadToken }
  | { state: "rejected"; refusal: E & { code: string; message: string; details?: Json } }
);

// Evidence for a dynamic alias must fit every mutation it can name. Keep the
// unions within one mutation's result or declared refusal intact.
type CommonEvidenceValue<
  M extends Contract<M>,
  K extends Alias<M>,
  Field extends "result" | "errors",
> = {
  [P in K]: (value: M[P][Field]) => void;
}[K] extends (value: infer V) => void
  ? V
  : never;

export interface ActionQueue<M extends Contract<M>> {
  enqueue<K extends Alias<M>>(
    alias: K,
    args: NoInfer<Args<M, K>>,
    options?: EnqueueOptions,
  ): Promise<Snapshot<M, K>>;
  get<K extends Alias<M>>(alias: K, id: string): Promise<Snapshot<M, K> | undefined>;
  page(options?: ActionPageOptions): Promise<ActionPage<M>>;
  observe<K extends Alias<M>>(
    alias: K,
    id: string,
    callback: (action: Snapshot<M, K> | undefined) => void,
  ): () => void;
  waiting(): Promise<ActionGate | undefined>;
  observeWaiting(callback: (gate: ActionGate | undefined) => void): () => void;
  /** First pending command in this ordering lane, using the journal's lane index. */
  head(orderKey: string): Promise<ListedAction<M> | undefined>;
  observeHead(
    orderKey: string,
    callback: (action: ListedAction<M> | undefined) => void,
  ): () => void;
  observeHeads(
    orderKeys: readonly string[],
    callback: (heads: ReadonlyMap<string, ListedAction<M> | undefined>) => void,
    batchSize?: number,
  ): () => void;
  /** Read heads and newer confirmations together. Match the view's history before projecting. */
  observeProjection(
    orderKeys: readonly string[],
    afterRevision: bigint,
    callback: (
      heads: ReadonlyMap<string, ListedAction<M> | undefined>,
      confirmed: readonly ListedAction<M>[],
    ) => void,
    batchSize?: number,
  ): () => void;
  observePage(options: ActionPageOptions, callback: (page: ActionPage<M>) => void): () => void;
  cancel<K extends Alias<M>>(alias: K, id: string): Promise<void>;
  reconcile<K extends Alias<M>>(
    alias: K,
    id: string,
    evidence: ActionEvidence<
      NoInfer<CommonEvidenceValue<M, K, "result">>,
      NoInfer<CommonEvidenceValue<M, K, "errors">>
    >,
  ): Promise<void>;
  retire<K extends Alias<M>>(alias: K, id: string): Promise<void>;
  retry<K extends Alias<M>>(alias: K, id: string): Promise<void>;
  forget<K extends Alias<M>>(
    alias: K,
    id: string,
    options?: { coveredBy: OfflineSubscription<unknown> },
  ): Promise<void>;
  purge(): Promise<void>;
  pause(): void;
  resume(): Promise<void>;
  credentialsChanged(): Promise<void>;
  lock(): void;
}

const batch = 16;
const budget = 5;
const leaseMs = 8_000;
const pollMs = 2_000;
function delay(attempt: number, floor = 0n) {
  const jitter = (0.75 + Math.random() / 2) * Math.min(60_000, 500 * 2 ** Math.min(attempt - 1, 7));
  return Math.min(Number.MAX_SAFE_INTEGER, Date.now() + Math.max(Math.ceil(jitter), Number(floor)));
}

function scopeWait(
  reason: string,
  failures: number,
  nextAt: number,
  serverDelay: bigint,
): ActionGate {
  const now = Date.now();
  const hard = Math.min(Number.MAX_SAFE_INTEGER, now + Number(serverDelay));
  const until = Math.max(nextAt, reason === "authorization_wait" ? now + 60_000 : 0, hard);
  if (serverDelay > 0n && hard === until) return { reason: "retry_after", failures, nextAt: until };
  return {
    reason,
    failures,
    nextAt: until,
    ...(serverDelay > 0n && { retryAfterUntil: hard }),
  };
}

function frame(row: {
  id: string;
  scope: string;
  alias: string;
  argsJson: string;
  contract: string;
  precondition?: string;
  expectedIncarnation?: string;
  expectedEntityVersion?: EntityVersion;
  orderKey?: string;
  intentId?: string;
}) {
  return JSON.stringify([
    1,
    row.scope,
    row.id,
    row.contract,
    row.alias,
    row.argsJson,
    row.precondition ?? null,
    row.orderKey ?? null,
    row.intentId ?? null,
    ...(row.expectedIncarnation === undefined ? [] : [row.expectedIncarnation]),
    ...(row.expectedEntityVersion === undefined ? [] : [["entity", row.expectedEntityVersion]]),
  ]);
}

export function createActionQueue<M extends Contract<M>>(
  options: ActionQueueOptions<M>,
): ActionQueue<M> {
  const { db, module, contract, session, signal, decoders, onError } = options;
  const endpoint = normalizeEndpoint(options.endpoint);
  const request = options.fetch ?? globalThis.fetch.bind(globalThis);
  if (![contract, db, module].every((field) => typeof field === "string" && field.length > 0))
    throw new TypeError("Missing action destination or contract");
  const first = session();
  if (!first || signal?.aborted) throw new Error("action_session_locked");
  const accountScope = scopeKey(endpoint, db, module, first);
  const { journal } = options;
  if (journal !== undefined && (typeof journal !== "string" || !journal.length))
    throw new TypeError("Expected a nonempty action journal name");
  // Ordinary queues keep their exact five-element addresses and command digests.
  // Never prefix a parcel ID or an account string, both of which are arbitrary.
  const scope =
    journal === undefined ? accountScope : JSON.stringify(["journal", journal, accountScope]);
  if (signal?.aborted) throw new Error("action_session_locked");
  let locked = false;
  let paused = false;
  let credentialGeneration = 0;
  let credentialRetryAt = 0;
  let purgeGeneration = 0;
  const admissions = new Map<string, Promise<void>>();
  let controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  let running: Promise<void> | undefined;
  let runningWorker: AbortSignal | undefined;
  let requested = false;
  let lastProbe = 0;
  let nextWake = pollMs;
  let channel: BroadcastChannel | undefined;
  const observers = new Set<() => void>();
  const confirmedRevisions = new Map<string, bigint>();
  let notifyOwner = false;
  const coordinator =
    options.sharedWorker && !options.fetch
      ? dispatchCoordinator(options.sharedWorker, JSON.stringify([scope, contract]), wake)
      : undefined;
  const retryUrl = new URL("v1/retry", endpoint);
  retryUrl.searchParams.set("db", db);
  const mutateUrl = new URL("v1/mutate", endpoint);
  const entityUrl = new URL("v1/mutate-entity", endpoint);

  function readSession() {
    if (signal?.aborted) lock();
    if (locked) throw new Error("action_session_locked");
    try {
      const current = session();
      if (current && scopeKey(endpoint, db, module, current) === accountScope && !locked)
        return current;
    } catch {
      /* An unreadable identity cannot own work in this scope. */
    }
    lock();
    throw new Error("action_session_locked");
  }
  function credentials() {
    const owner = readSession();
    try {
      // Check the wire value before a probe can impose a wait on every tab.
      // JSON accessors can also revoke or rotate the login while encoding.
      const value = snapshotCredentials(owner.credentials);
      if (value == null) return undefined;
      const latest = snapshotCredentials(readSession().credentials);
      if (latest == null || (!Object.is(latest, value) && serialize(latest) !== serialize(value)))
        return undefined;
      return value;
    } catch {
      return undefined;
    }
  }
  // Credentials belong to this worker. A peer with the same account may be
  // ready to send immediately, so never put this delay in the shared journal.
  function waitForCredentials(wait: boolean) {
    const previous = credentialRetryAt;
    if (wait) coordinator?.release();
    credentialRetryAt = wait ? Date.now() + 60_000 : 0;
    if (credentialRetryAt !== previous) for (const refresh of observers) refresh();
  }
  function current() {
    try {
      readSession();
      return true;
    } catch {
      return false;
    }
  }
  function changed() {
    if (!current()) return;
    for (const refresh of observers) refresh();
    try {
      channel?.postMessage(1);
    } catch {
      /* Indexed reads also run at the foreground poll. */
    }
  }
  function wake() {
    if (locked || paused) return;
    if (timer !== undefined) clearTimeout(timer);
    timer = setTimeout(tick, 0);
  }
  function tick() {
    timer = undefined;
    if (!current()) return;
    for (const refresh of observers) refresh();
    if (paused) {
      if (observers.size) timer = setTimeout(tick, pollMs);
    } else void pump().catch(reportStorage);
  }
  function reportStorage() {
    if (current()) onError?.("action_storage_unavailable");
  }
  function foreground() {
    if (!current()) return;
    if (paused) for (const refresh of observers) refresh();
    lastProbe = 0;
    wake();
  }
  function onMessage() {
    if (!current()) return;
    for (const refresh of observers) refresh();
    // An idle peer will discover pending work on its bounded poll. A wake on every
    // settlement would turn competing tabs into a busy loop.
  }
  function pause() {
    paused = true;
    coordinator?.release();
    if (timer !== undefined) clearTimeout(timer);
    timer = undefined;
    controller.abort();
    controller = new AbortController();
    if (!locked && observers.size) timer = setTimeout(tick, pollMs);
  }
  function lock() {
    if (locked) return;
    locked = true;
    pause();
    coordinator?.close();
    observers.clear();
    confirmedRevisions.clear();
    admissions.clear();
    channel?.close();
    channel = undefined;
    signal?.removeEventListener("abort", lock);
    for (const event of ["online", "pageshow", "focus"])
      globalThis.removeEventListener?.(event, foreground);
    globalThis.document?.removeEventListener("visibilitychange", foreground);
  }

  // Only an alias-specific read can narrow the alias of a foreign row.
  function snapshot<K extends Alias<M>>(row: StoredAction, alias: K): Snapshot<M, K>;
  function snapshot(row: StoredAction): ListedAction<M>;
  function snapshot<K extends Alias<M>>(
    row: StoredAction,
    alias?: K,
  ): Snapshot<M, K> | IncompatibleAction {
    readSession();
    if (alias !== undefined && row.alias !== alias) throw new Error("Action alias mismatch");
    const fields = {
      id: row.id,
      contract: row.contract,
      ...(row.version === 1 && { argsJson: row.argsJson }),
      ...(row.key !== undefined && { requestId: row.key }),
      ...(row.expectedIncarnation !== undefined && {
        expectedIncarnation: row.expectedIncarnation,
      }),
      ...(row.expectedEntityVersion !== undefined && {
        expectedEntityVersion: row.expectedEntityVersion,
      }),
      ...(row.precondition !== undefined && { expectedRevision: BigInt(row.precondition) }),
      generation: row.generation,
      sequence: row.sequence,
      status: row.status,
      certainty: row.certainty,
      attempts: row.attempts,
      reason: row.reason,
      ...(row.intentId !== undefined && { intentId: row.intentId }),
      ...(row.nextAt !== undefined && { nextAt: row.nextAt }),
      ...(row.proof !== undefined && { proof: row.proof }),
      ...(row.proofToken !== undefined && { proofToken: row.proofToken }),
    };
    if (row.version === 0 || row.contract !== contract)
      return {
        ...fields,
        alias: row.alias,
        compatible: false,
        status:
          row.certainty === "decided" || row.status === "cancelled" || row.status === "retired"
            ? row.status
            : "blocked",
        ...(row.receipt?.metadata && { metadata: row.receipt.metadata }),
        reason: row.version === 0 ? row.reason : "contract_changed",
      };
    const base = { ...fields, alias: row.alias as K, compatible: true as const };
    if (
      credentialRetryAt &&
      (row.status === "queued" || row.status === "retry") &&
      (row.nextAt ?? 0) <= Date.now()
    )
      return {
        ...base,
        status: "auth",
        reason: "credentials_unavailable",
        nextAt: credentialRetryAt,
      };
    const r = row.receipt;
    if (!r) return base;
    const meta = r.metadata ? { metadata: r.metadata } : {};
    if (r.state === "confirmed" && "value" in r) {
      try {
        const decoder =
          decoders && Object.hasOwn(decoders, base.alias) ? decoders[base.alias] : undefined;
        readSession(); // A decoder getter or a preceding row may have retired this login.
        const value = decoder ? decoder(r.value) : (r.value as M[K]["result"]);
        return {
          ...base,
          ...meta,
          receipt: { state: "confirmed", value, reason: r.reason, ...meta },
        };
      } catch {
        return { ...base, ...meta, reason: "application_decode_failed" };
      }
    }
    if (r.state === "rejected" && r.refusal) {
      const failure = r.refusal;
      const refusal: ActionRefusal<M[K]["errors"]> = {
        ...failure,
        declared: (...codes) =>
          codes.some((code) => code === failure.code) ? (failure as M[K]["errors"]) : undefined,
      };
      return {
        ...base,
        ...meta,
        receipt: { state: "rejected", reason: r.reason, ...meta, refusal },
      };
    }
    return base;
  }

  async function load<K extends Alias<M>>(alias: K, id: string) {
    readSession();
    const row = await actionStore.get(scope, id);
    readSession();
    return row?.alias === alias ? row : undefined;
  }
  async function get<K extends Alias<M>>(alias: K, id: string) {
    const row = await load(alias, id);
    const value = row && snapshot(row, alias);
    readSession();
    return value;
  }
  async function page(opts: ActionPageOptions = {}) {
    readSession();
    const result = await actionStore.page(scope, opts);
    readSession();
    const items = result.items.map((row) => snapshot(row));
    readSession();
    return { ...result, items };
  }

  // At most one read per observer is in flight. A notification during a read
  // requests another pass. Missed broadcasts are covered by indexed polling.
  function observe<T>(
    read: () => Promise<T>,
    stamp: (value: T) => string,
    callback: (value: T) => void,
  ) {
    readSession();
    let busy = false;
    let dirty = false;
    let last: string | undefined;
    async function refresh() {
      if (busy) {
        dirty = true;
        return;
      }
      busy = true;
      try {
        do {
          dirty = false;
          const value = await read();
          if (!observers.has(refresh) || !current()) break;
          const version = stamp(value);
          if (last !== version) {
            last = version;
            try {
              callback(value);
            } catch {
              if (current()) onError?.("action_observer_failed");
            }
          }
        } while (dirty);
      } catch {
        reportStorage();
      } finally {
        busy = false;
      }
    }
    observers.add(refresh);
    if (paused && timer === undefined) timer = setTimeout(tick, pollMs);
    void refresh();
    return () => {
      observers.delete(refresh);
    };
  }

  function observeHeads(
    orderKeys: readonly string[],
    callback: (
      heads: ReadonlyMap<string, ListedAction<M> | undefined>,
      confirmed: readonly ListedAction<M>[],
    ) => void,
    batchSize: number = actionLimits.page,
    after?: bigint,
  ) {
    if (!Number.isSafeInteger(batchSize) || batchSize < 1)
      throw new RangeError("Invalid action read batch size");
    const unique = new Set(orderKeys);
    const keys = [...unique];
    const projection: Projection | undefined =
      after === undefined
        ? undefined
        : { after, keys: unique, revisions: confirmedRevisions, confirmed: new Map() };
    return observe(
      async () => {
        readSession();
        const rows = await actionStore.heads(scope, keys, batchSize, projection);
        readSession();
        if (projection) {
          // A peer may have saved a newer view and removed its receipt between
          // two polls, leaving an apparently unchanged journal. Check the view
          // after this read and before publishing heads or suppressing duplicates.
          await refreshProjectedViews(accountScope);
          readSession();
        }
        const heads = new Map<string, ListedAction<M> | undefined>();
        for (const [i, key] of keys.entries()) {
          const row = rows[i];
          heads.set(key, row && snapshot(row));
        }
        const confirmed: ListedAction<M>[] = [];
        if (projection) {
          for (const row of projection.confirmed.values()) {
            if (row) confirmed.push(snapshot(structuredClone(row)));
          }
        }
        readSession();
        return { heads, confirmed };
      },
      ({ heads, confirmed }) =>
        JSON.stringify([
          [...heads.values()].map((row) => row && [row.id, row.generation, row.status, row.nextAt]),
          confirmed.map((row) => row.id),
        ]),
      ({ heads, confirmed }) => callback(heads, confirmed),
    );
  }

  // Reserve the lane before argument accessors can record another gesture.
  // Even a failed reservation must leave its predecessor ahead of its successors.
  function reserveLane(orderKey: string) {
    const previous = admissions.get(orderKey);
    let finish!: () => void;
    const done = new Promise<void>((resolve) => {
      finish = () => resolve(previous);
    });
    admissions.set(orderKey, done);
    void done.then(() => {
      if (admissions.get(orderKey) === done) admissions.delete(orderKey);
    });
    return { previous, finish };
  }

  async function enqueue<K extends Alias<M>>(
    alias: K,
    args: NoInfer<Args<M, K>>,
    opts: EnqueueOptions = {},
  ) {
    readSession();
    const generation = purgeGeneration;
    const owner = () => generation === purgeGeneration && current();
    const { orderKey } = opts;
    const lane = orderKey === undefined ? undefined : reserveLane(orderKey);
    try {
      const argsJson = freezeArgs(args);
      const { intentId, expectedRevision, expectedIncarnation } = opts;
      if (expectedIncarnation !== undefined && decimalCounter(expectedIncarnation) === "0")
        throw new TypeError("An action requires a nonzero history incarnation");
      const precondition = encodeExpectedRevision(expectedRevision);
      const version = checkedEntityVersion(opts.expectedEntityVersion);
      checkPreparedGuards(precondition, version);
      const input = {
        scope,
        id: crypto.randomUUID(),
        alias,
        argsJson,
        contract,
        ...(intentId !== undefined && { intentId }),
        ...(orderKey !== undefined && { orderKey }),
        ...(precondition !== null && { precondition }),
        ...(expectedIncarnation !== undefined && { expectedIncarnation }),
        ...(version !== undefined && { expectedEntityVersion: version }),
      };
      const [probe, digest] = await Promise.all([
        actionStore.probeScope(scope, owner),
        intentDigest(frame(input)),
        lane?.previous,
      ]);
      const row = await actionStore.enqueue({ ...input, digest }, owner, probe);
      readSession();
      changed();
      notifyOwner = true;
      wake();
      const value = snapshot(row, alias);
      readSession();
      return value;
    } finally {
      lane?.finish();
    }
  }

  async function change(row: StoredAction, patch: Partial<StoredAction>, guard = current) {
    const updated = await actionStore.update(
      row,
      (r) => {
        const next = { ...r, ...patch };
        if (!["sending", "auth", "retry", "queued"].includes(next.status)) delete next.nextAt;
        return next;
      },
      guard,
    );
    if (updated && current()) changed();
    return updated;
  }
  // An HTTP fetch and its body are both bounded, even with an injected transport
  // that ignores abort. Only the worker that still owns the generation can settle.
  async function exchange(url: URL, init: RequestInit, worker: AbortSignal, dispatch?: () => void) {
    const deadline = AbortSignal.timeout(6_000);
    const abort = AbortSignal.any([worker, deadline]);
    abort.throwIfAborted();
    let end!: () => void;
    const interrupted = new Promise<never>((_, reject) => {
      end = () => reject(new Error("action_exchange_interrupted"));
      abort.addEventListener("abort", end, { once: true });
    });
    let response: Response | undefined;
    async function receive() {
      const reply = await request(new URL(url), {
        ...init,
        signal: abort,
        redirect: "error",
        cache: "no-store",
      });
      if (abort.aborted) {
        void reply.body?.cancel().catch(() => {});
        throw abort.reason;
      }
      response = reply;
      if (unsupportedProtocol(response) || (init.method === "GET" && response.status !== 200)) {
        // An incompatible body cannot establish an identity or a receipt.
        // Keep the status and Retry-After without waiting for that body.
        void response.body?.cancel().catch(() => {});
        return { response, raw: "" };
      }
      const bytes = await responseBytes(response, abort);
      return { response, raw: new TextDecoder("utf-8", { fatal: true }).decode(bytes) };
    }
    try {
      dispatch?.();
      return await Promise.race([receive(), interrupted]);
    } catch (error) {
      if (!response) throw error;
      // Keep HTTP advice even if the body disconnects, times out or is invalid UTF-8.
      // An empty body cannot be interpreted as a mutation receipt.
      return { response, raw: "" };
    } finally {
      abort.removeEventListener("abort", end);
    }
  }

  async function send(row: StoredAction, identity: RetryIdentity, worker: AbortSignal) {
    const active = () => !worker.aborted && !paused && current();
    if (!active() || row.contract !== contract) return;
    if (row.digest !== (await intentDigest(frame(row)))) {
      await change(row, { status: "blocked", reason: "invalid_envelope" }, active);
      return;
    }
    const prior = row.certainty === "unknown";
    // Waiting for a login does not exhaust the budget. A renewal resets it.
    if (row.attempts >= budget && row.status !== "auth") {
      await change(row, { status: "blocked", reason: "attempt_budget_exhausted" }, active);
      return;
    }
    const source = row.key
      ? row.source
      : row.source && row.source.incarnation !== identity.incarnation
        ? row.source
        : identity;
    if (!source || !usableIdentity(source)) {
      await change(row, { status: "blocked", reason: "retry_identity_unavailable" }, active);
      return;
    }
    // A first offline action may precede the first retry-identity probe.
    // Never mint its key in a replacement deployment at the same URL.
    if (
      row.expectedIncarnation !== undefined &&
      BigInt(row.expectedIncarnation) !== BigInt(`0x${source.incarnation}`)
    ) {
      await change(row, { status: "blocked", reason: "wrong_history" }, active);
      return;
    }
    // A move may accept its predecessor's incarnation. Only Flower can decide that.
    const key = scopedKey(source, row.digest);
    if (row.key && row.key !== key) {
      await change(row, { status: "blocked", reason: "invalid_envelope" }, active);
      return;
    }
    if (!active()) return;
    if (credentials() === undefined) {
      waitForCredentials(true);
      return true;
    }
    // A login can change while IndexedDB is committing the claim. Its
    // renewal scan skips sending rows, so this worker must observe it.
    const generation = credentialGeneration;
    const loginRenewed = () => generation !== credentialGeneration && credentials() !== undefined;
    const claim = await change(
      row,
      {
        status: "sending",
        certainty: "unknown",
        source,
        key,
        reason: "dispatch_claimed",
        attempts: row.attempts + 1,
        nextAt: Date.now() + leaseMs,
      },
      active,
    );
    if (!claim) return;
    let decision: ActionDecision;
    let started = false;
    try {
      worker.throwIfAborted();
      const creds = credentials();
      if (creds === undefined || generation !== credentialGeneration)
        throw new Error("credentials_unavailable");
      const body = actionBody(
        db,
        module,
        row.alias,
        row.argsJson,
        key,
        row.precondition ?? null,
        creds,
        row.expectedEntityVersion,
      );
      readSession();
      worker.throwIfAborted();
      const { response, raw } = await exchange(
        row.expectedEntityVersion === undefined ? mutateUrl : entityUrl,
        {
          method: "POST",
          headers: { "content-type": "application/json", accept: "application/json" },
          body,
        },
        worker,
        () => {
          started = true;
        },
      );
      decision = classifyReply(raw, response, db, prior, row.expectedEntityVersion !== undefined);
    } catch {
      if (!started) {
        // Only this owner can prove it lost credentials or paused before fetch.
        // Release the claim without charging an attempt or delaying a peer.
        if (!current()) return;
        if (!worker.aborted && generation === credentialGeneration) waitForCredentials(true);
        const released = await actionStore.update(
          claim,
          (r) => {
            // Restore an interrupted login wait unless a renewal already
            // passed this claim. Check under the same lock as authPage.
            const renewed = row.status === "auth" && loginRenewed();
            const waiting = row.status === "auth" && !renewed;
            const ready = row.certainty === "never-sent" ? "queued" : "retry";
            return {
              ...r,
              status: waiting ? "auth" : ready,
              certainty: row.certainty,
              attempts: renewed ? 0 : row.attempts,
              nextAt: Date.now(),
              reason: waiting ? row.reason : renewed ? "credentials_renewed" : "dispatch_paused",
            };
          },
          current,
        );
        if (released && current()) changed();
        return true;
      }
      decision = networkFailure();
    }
    if (!current()) return;
    const denied =
      decision.state === "auth" ||
      (decision.state === "verify" && decision.reason === "access_denied");
    const transitions = options.transitions?.() ?? defaultTransitions;
    let auth = false;
    const settled = await actionStore.update(
      claim,
      (r, hold) => {
        // Check for renewal under the same write lock that installs the wait.
        // A later renewal will see both the row and its gate in IndexedDB.
        const renewed = denied && loginRenewed();
        // A transient failure of the old login still needs backoff and may
        // have executed. Do not spend the new login's attempts on it.
        const resetBudget = row.status === "auth" && decision.state === "retry" && loginRenewed();
        auth = denied && !renewed;
        const { state, attempts, certainty, reason, waiting, definitive } = transitions.settle(
          decision,
          resetBudget ? 0 : claim.attempts,
          budget,
          renewed,
        );
        const floor = decision.retryAfterMs ?? 0n;
        let nextAt = renewed ? Date.now() : delay(Math.max(1, attempts), floor);
        if (auth || floor) {
          const gate = scopeWait(auth ? "authorization_wait" : "retry_after", 1, nextAt, floor);
          hold(gate);
          nextAt = gate.nextAt;
        }
        const { nextAt: _lease, ...rest } = r;
        return {
          ...rest,
          status: state,
          attempts,
          certainty,
          reason,
          ...(waiting && { nextAt }),
          ...(definitive && { receipt: decision }),
        };
      },
      current,
    );
    if (!settled || !current()) return;
    changed();
    return auth || !!decision.retryAfterMs;
  }

  async function drain(worker: AbortSignal, prefer: boolean) {
    const active = () => !paused && !worker.aborted && current();
    if (!active() || credentialRetryAt > Date.now()) return;
    if (coordinator) {
      if (credentials() === undefined) {
        waitForCredentials(true);
        return;
      }
      const notify = notifyOwner;
      notifyOwner = false;
      if (!(await coordinator.turn(notify, prefer)) || !active()) return;
    }
    const probe = await actionStore.probeScope(scope, active);
    const { gate } = probe;
    if (!active() || (gate && gate.nextAt > Date.now())) return;
    const rows = await actionStore.due(scope, contract, Date.now(), batch);
    if (!active()) return;
    waitForCredentials(credentials() === undefined);
    if (credentialRetryAt || !active()) return;
    if (!rows.length && Date.now() - lastProbe < 60_000) return;
    const generation = credentialGeneration;
    let identity: RetryIdentity;
    let floor = 0n;
    let denied = false;
    let unavailable = "retry_identity_unavailable";
    try {
      const { response, raw } = await exchange(
        retryUrl,
        { method: "GET", headers: { accept: "application/json" } },
        worker,
      );
      floor = httpInfo(response).retryAfterMs ?? 0n;
      if (!raw) {
        denied = response.status === 401 || response.status === 403;
        throw new Error("retry_identity_unavailable");
      }
      identity = decodeRetryIdentity(raw);
      if (!usableIdentity(identity)) {
        unavailable = "retry_identity_uninitialized";
        throw new Error(unavailable);
      }
      if (retryIdentityRegressed(probe.identity, identity)) {
        unavailable = "retry_identity_regressed";
        throw new Error(unavailable);
      }
    } catch {
      if (!active()) return;
      const failures = Math.min(8, (gate?.failures ?? 0) + 1);
      const wait = scopeWait(
        denied ? "authorization_wait" : unavailable,
        failures,
        delay(failures, floor),
        floor,
      );
      await actionStore.setGate(
        scope,
        () => {
          // A renewal can inspect the gate while this write is waiting for
          // IndexedDB. Recheck under the lock and keep any server deadline.
          if (
            wait.reason === "authorization_wait" &&
            generation !== credentialGeneration &&
            credentials() !== undefined
          ) {
            if (wait.retryAfterUntil === undefined) return;
            return { reason: "retry_after", failures, nextAt: wait.retryAfterUntil };
          }
          return wait;
        },
        active,
        undefined,
        probe.generation,
      );
      return;
    }
    if (!active() || !(await actionStore.remember(scope, identity, active, probe))) return;
    lastProbe = Date.now();
    if (gate) await actionStore.setGate(scope, undefined, active, gate, probe.generation);
    let settledAny = false;
    for (const row of rows) {
      if (!active()) return;
      const hold = await send(row, identity, worker);
      if (hold) return;
      if (hold === false) settledAny = true;
    }
    if (rows.length) {
      const firstDue = await actionStore.nextDue(scope, contract);
      // Another tab can hold every dispatch slot. Avoid a tight claim loop
      // when ready work exists but this worker made no progress.
      if (firstDue !== undefined)
        nextWake = Math.max(settledAny ? 0 : 250, Math.min(pollMs, firstDue - Date.now()));
    }
  }
  function pump(freshBatch = false): Promise<void> {
    if (paused || locked) return Promise.resolve();
    if (running) {
      if (freshBatch || runningWorker?.aborted) {
        // The running batch may have read its rows before an explicitly
        // resumed gesture was recorded. Preserve the request for a turn
        // and let simultaneous resumes share the same follow-up batch.
        const owner = controller.signal;
        return running.then(() => {
          if (owner.aborted) return;
          return running ?? pump(freshBatch);
        });
      }
      requested = true;
      return running;
    }
    const worker = controller.signal;
    runningWorker = worker;
    nextWake = pollMs;
    running = drain(worker, freshBatch)
      .catch((error) => {
        if (!worker.aborted) throw error;
      })
      .finally(() => {
        running = undefined;
        runningWorker = undefined;
        if (!paused && !locked) {
          if (timer !== undefined) clearTimeout(timer);
          timer = setTimeout(tick, requested ? 0 : nextWake);
          requested = false;
        }
      });
    return running;
  }
  async function head(orderKey: string) {
    readSession();
    const [row] = await actionStore.heads(scope, [orderKey]);
    readSession();
    const value = row && snapshot(row);
    readSession();
    return value;
  }
  async function waiting() {
    readSession();
    const gate = await actionStore.gate(scope);
    readSession();
    return gate;
  }
  async function resume() {
    readSession();
    paused = false;
    await pump(true);
  }
  async function credentialsChanged() {
    const generation = ++credentialGeneration;
    const owner = controller.signal;
    waitForCredentials(credentials() === undefined);
    if (credentialRetryAt) return;
    const renewed = () => !owner.aborted && generation === credentialGeneration && current();
    try {
      const gate = await actionStore.gate(scope);
      if (!renewed()) return;
      if (gate?.reason === "authorization_wait")
        await actionStore.setGate(scope, undefined, renewed, gate);
      let after = 0;
      for (let visited = 0; visited < actionLimits.entries; visited += batch) {
        const page = await actionStore.authPage(scope, batch, after);
        for (const row of page.items) {
          if (!renewed()) return;
          if (row.contract !== contract) continue;
          await change(
            row,
            {
              status: "retry",
              attempts: 0,
              reason: "credentials_renewed",
              nextAt: Date.now(),
            },
            renewed,
          );
        }
        if (page.next === undefined || !renewed()) break;
        after = page.next;
      }
      if (renewed()) await pump(true);
    } catch (error) {
      // A newer pause or renewal can fence an IndexedDB write already in progress.
      if (renewed()) throw error;
    }
  }

  signal?.addEventListener("abort", lock, { once: true });
  for (const event of ["online", "pageshow", "focus"])
    globalThis.addEventListener?.(event, foreground);
  globalThis.document?.addEventListener("visibilitychange", foreground);
  if (typeof BroadcastChannel !== "undefined") {
    void intentDigest(scope)
      .then((hash) => {
        if (locked) return;
        channel = new BroadcastChannel(`flower-actions-v1-${hash}`);
        channel.onmessage = onMessage;
      })
      .catch(() => {});
  }
  wake();
  return {
    enqueue,
    get,
    page,
    pause,
    resume,
    credentialsChanged,
    lock,
    observe: (alias, id, cb) =>
      observe(
        () => get(alias, id),
        (s) => (s ? `${s.generation}:${s.status}:${s.nextAt}` : "absent"),
        cb,
      ),
    waiting,
    observeWaiting: (cb) => observe(waiting, (g) => JSON.stringify(g) ?? "ready", cb),
    head,
    observeHeads: (keys, cb, size) => observeHeads(keys, (heads) => cb(heads), size),
    observeProjection: (keys, after, cb, size) => {
      encodeExpectedRevision(after);
      return observeHeads(keys, cb, size, after);
    },
    observeHead: (orderKey, cb) => observeHeads([orderKey], (heads) => cb(heads.get(orderKey))),
    observePage: (opts, cb) =>
      observe(
        () => page(opts),
        (p) =>
          JSON.stringify([p.next, p.items.map((a) => [a.id, a.generation, a.status, a.nextAt])]),
        cb,
      ),
    async cancel(alias, id) {
      const row = await load(alias, id);
      if (
        row?.certainty !== "never-sent" ||
        row.status === "cancelled" ||
        !(await change(row, { status: "cancelled", reason: "cancelled_locally" }))
      )
        throw new Error("action_cannot_cancel");
    },
    async retire(alias, id) {
      let row = await load(alias, id);
      // Only an explicit retirement can persist a cross-contract block.
      // Fence the original generation first so a concurrent send wins.
      if (
        row?.certainty === "not-executed" &&
        row.contract !== contract &&
        row.status !== "blocked"
      )
        row = await change(row, { status: "blocked", reason: "contract_changed" });
      if (
        row?.status !== "blocked" ||
        row.certainty !== "not-executed" ||
        !(await change(row, { status: "retired", reason: "retired_by_user" }))
      )
        throw new Error("action_cannot_retire");
      wake();
    },
    async retry(alias, id) {
      const row = await load(alias, id);
      if (
        !row ||
        row.contract !== contract ||
        row.reason !== "attempt_budget_exhausted" ||
        !(await change(row, {
          status: "retry",
          attempts: 0,
          nextAt: Date.now(),
          reason: "manual_retry",
        }))
      )
        throw new Error("action_cannot_retry");
      wake();
    },
    async reconcile(alias, id, evidence) {
      const row = await load(alias, id);
      const { state, source, actionId } = evidence;
      if (
        !row ||
        row.contract !== contract ||
        row.certainty !== "unknown" ||
        actionId !== id ||
        (state !== "confirmed" && state !== "rejected") ||
        typeof source !== "string" ||
        !source.trim()
      )
        throw new Error("action_evidence_mismatch");
      const reason = "business_evidence";
      const proofToken =
        state === "confirmed" && evidence.readToken !== undefined
          ? readToken(evidence.readToken)
          : undefined;
      if (
        proofToken &&
        (proofToken.database !== db ||
          BigInt(proofToken.incarnation).toString(16).padStart(16, "0") !== row.source?.incarnation)
      )
        throw new Error("action_evidence_mismatch");
      const receipt: ActionDecision =
        state === "confirmed"
          ? {
              state: "confirmed",
              uncertain: false,
              reason,
              value: JSON.parse(freezeArgs(evidence.value)),
            }
          : {
              state: "rejected",
              uncertain: false,
              reason,
              refusal: JSON.parse(freezeArgs(evidence.refusal)),
            };
      if (
        !(await change(row, {
          status: receipt.state === "confirmed" ? "confirmed" : "rejected",
          certainty: "decided",
          reason,
          receipt,
          proof: source,
          ...(proofToken && { proofToken }),
        }))
      )
        throw new Error("action_changed");
    },
    async forget(alias, id, options) {
      const required = options && captureSavedView(options.coveredBy);
      if (options && !required) throw new Error("action_cannot_forget");
      const row = await load(alias, id);
      if (!row || !(await actionStore.forget(scope, row.id, current, required)))
        throw new Error("action_cannot_forget");
      changed();
    },
    async purge() {
      readSession();
      pause();
      purgeGeneration++;
      admissions.clear();
      await actionStore.purge(scope, current);
      confirmedRevisions.clear();
      changed();
    },
  };
}
