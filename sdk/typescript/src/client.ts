import { type SharedWorkerOption, sharedWatch } from "./coordinator.js";
import { normalizeEndpoint } from "./endpoint.js";
import {
  encodeExpectedRevision,
  freezeArgs,
  frozenMutationBody,
  type Json,
  serialize,
  snapshotCredentials,
} from "./json.js";
import { type OfflineScope, scopeKey, viewKey } from "./offline-key.js";
import { type PagePlan, watchPages } from "./offline-pages.js";
import {
  invalidateOfflineScope,
  type OfflineSubscription,
  type OfflineWatchOptions,
  type SavedViewSubscription,
  startOfflineWatch,
} from "./offline-watch.js";
import {
  type CursorOptions,
  type CursorPage,
  cursorRead,
  type ExportOptions,
  exportPages,
  type NumberedOptions,
  type NumberedPage,
  navigate,
  numberedRead,
  type PageNavigation,
  type PageRead,
  type PageState,
  type PageVersion,
  pageSize,
  receivePage,
} from "./pagination.js";
import {
  type CallError,
  type CallResult,
  decodeCall,
  encodeReadBound,
  identityChanged,
  invalidResponse,
  type ReadToken,
  responseBytes,
  transportError,
  unsupportedProtocol,
  type WriteResult,
} from "./protocol.js";
import { defaultMaxWatchEventBytes } from "./sse.js";
import {
  credentialsChanged,
  credentialsUnavailable,
  startWatch,
  unavailableCredentialsError,
  type WatchObserver,
  type WatchOptions,
  type WatchSubscription,
} from "./watch.js";

export type { Json } from "./json.js";
export interface ClientOptions {
  /** Absolute HTTP(S) base URL, optionally including a reverse proxy path. */
  endpoint: string | URL;
  db: string;
  module: string;
  /** Synchronously read the current JSON credentials. */
  credentials?: () => Json | undefined;
  /** Maximum bytes buffered per watch event or HTTP refusal. Defaults to 16 MiB. */
  maxWatchEventBytes?: number;
  fetch?: typeof globalThis.fetch;
  /** Share identical watches within this browser origin. Custom fetch stays local. */
  sharedWorker?: SharedWorkerOption;
}

export interface RequestOptions {
  signal?: AbortSignal;
}

export interface QueryOptions extends RequestOptions {
  /** Require a read at least as recent as this token from the same database. */
  atLeast?: ReadToken;
}

export interface MutationOptions extends RequestOptions {
  idempotencyKey?: string;
  /** Require the database to be at this revision when applying the mutation. */
  expectedRevision?: bigint;
}

export type MutationResult<T, E> = WriteResult<T, E> & { idempotencyKey: string };

export interface PreparedMutation<T, E> {
  readonly idempotencyKey: string;
  send(options?: RequestOptions): Promise<MutationResult<T, E>>;
}

interface Method {
  args: unknown;
  result: unknown;
  errors: unknown;
}
export type Contract<C> = { [K in keyof C]: Method };
export type Alias<C> = Extract<keyof C, string>;
// A generated Json type includes an open string-keyed object. Leave it intact,
// including its recursive arrays and objects.
type OpenObject<T> = T extends object ? (string extends keyof T ? true : never) : never;
type ClosedKeys<T> = T extends readonly unknown[]
  ? never
  : T extends object
    ? string extends keyof T
      ? never
      : keyof T
    : never;
type Field<T, P extends PropertyKey> = T extends unknown
  ? P extends keyof T
    ? T[P]
    : never
  : never;

// Flower checks each named object's member set. A dynamic alias cannot send
// another candidate's extra keys, even when TypeScript's intersection would
// otherwise accept them. Generated {} represents an empty JSON object.
type WireArgs<T, Candidates> =
  true extends OpenObject<T>
    ? T
    : T extends readonly unknown[]
      ? { [P in keyof T]: WireArgs<T[P], Field<Candidates, P>> }
      : T extends object
        ? keyof T extends never
          ? Record<string, never>
          : { [P in keyof T]: WireArgs<T[P], Field<Candidates, P>> } & {
              [P in Exclude<ClosedKeys<Candidates>, keyof T>]?: never;
            }
        : T;
export type Args<C extends Contract<C>, K extends Alias<C>> = {
  [P in K]: (args: WireArgs<C[P]["args"], C[K]["args"]>) => void;
}[K] extends (args: infer A) => void
  ? A
  : never;

type Row<Result> = Result extends readonly (infer T)[] ? T : never;
type ListAlias<C extends Contract<C>> = {
  [K in Alias<C>]: C[K]["result"] extends readonly unknown[] ? K : never;
}[Alias<C>];

export interface FlowerClient<Q extends Contract<Q>, M extends Contract<M>> {
  cursorPage<K extends ListAlias<Q>>(
    name: K,
    args: NoInfer<Args<Q, K>>,
    options: CursorOptions,
  ): Promise<CallResult<CursorPage<Row<Q[K]["result"]>>, Q[K]["errors"]>>;
  numberedPage<K extends ListAlias<Q>>(
    name: K,
    args: NoInfer<Args<Q, K>>,
    options: NumberedOptions,
  ): Promise<CallResult<NumberedPage<Row<Q[K]["result"]>>, Q[K]["errors"]>>;
  watchPage<K extends ListAlias<Q>>(
    name: K,
    args: NoInfer<Args<Q, K>>,
    options: NumberedOptions,
    observe: (state: PageState<Row<Q[K]["result"]>, Q[K]["errors"]>) => void,
  ): PageNavigation;
  exportSql<K extends ListAlias<Q>>(
    name: K,
    args: NoInfer<Args<Q, K>>,
    options: ExportOptions<Row<Q[K]["result"]>>,
  ): Promise<PageVersion>;
  /** Cancel pending requests, clear watches and retire prepared intents when switching accounts. */
  invalidateIdentity(): void;
  watch<K extends Alias<Q>>(
    name: K,
    args: NoInfer<Args<Q, K>>,
    options: WatchOptions<Q[K]["result"], Q[K]["errors"]>,
  ): WatchSubscription<Q[K]["result"]>;
  watchOffline<K extends Alias<Q>>(
    name: K,
    args: NoInfer<Args<Q, K>>,
    options: OfflineWatchOptions<Q[K]["result"], Q[K]["errors"]>,
  ): OfflineSubscription<Q[K]["result"]>;
  invalidateOfflineScope(scope: OfflineScope): Promise<void>;
  query<K extends Alias<Q>>(
    name: K,
    args: NoInfer<Args<Q, K>>,
    options?: QueryOptions,
  ): Promise<CallResult<Q[K]["result"], Q[K]["errors"]>>;
  mutate<K extends Alias<M>>(
    name: K,
    args: NoInfer<Args<M, K>>,
    options?: MutationOptions,
  ): Promise<MutationResult<M[K]["result"], M[K]["errors"]>>;
  prepareMutation<K extends Alias<M>>(
    name: K,
    args: NoInfer<Args<M, K>>,
    options?: Omit<MutationOptions, "signal">,
  ): PreparedMutation<M[K]["result"], M[K]["errors"]>;
}

function newKey(): string {
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), (n) =>
    n.toString(16).padStart(2, "0"),
  ).join("");
}

export function createClient<Q extends Contract<Q>, M extends Contract<M>>(
  options: ClientOptions,
): FlowerClient<Q, M> {
  return createPagingClient<Q, M>(options);
}

type OfflinePageOptions<P, A, T, E> = OfflineWatchOptions<T, E> &
  PagePlan<P, A, T> & {
    /** Open the saved view without sending anonymous requests. */
    requireCredentials?: boolean;
    /** Ask the server for a fresh revision even if a matching stream is open. */
    fresh?: boolean;
    /** Application refusal when a page belongs to another principal. */
    scopeChangeCode?: string;
    /** Check for a newer saved view when polling the action journal. */
    refreshOnProjection?: boolean;
    /** A larger download budget can expand coverage without changing the revision. */
    coverage?(value: T): number;
    /** A newer database revision can cover the same version of this paged view. */
    sameVersion?(saved: T, next: T): boolean;
  };

interface PageCallbacks {
  onHeaders(response: Response): void;
  onAccessRefused(): void;
}

// The delivery example also needs to follow cursors before publishing a
// snapshot. Keep the collector internal until more guests share its contract.
export function createPagingClient<Q extends Contract<Q>, M extends Contract<M>>(
  options: ClientOptions,
): FlowerClient<Q, M> & {
  queryWithCredentials<K extends Alias<Q>>(
    name: K,
    args: NoInfer<Args<Q, K>>,
    signal: AbortSignal,
  ): Promise<CallResult<Q[K]["result"], Q[K]["errors"]>>;
  watchOfflinePages<K extends Alias<Q>, T>(
    name: K,
    firstPage: () => NoInfer<Args<Q, K>>,
    options: OfflinePageOptions<Q[K]["result"], Args<Q, K>, T, Q[K]["errors"]>,
  ): SavedViewSubscription<T>;
} {
  const { db, module, credentials, maxWatchEventBytes = defaultMaxWatchEventBytes } = options;
  if (!Number.isSafeInteger(maxWatchEventBytes) || maxWatchEventBytes < 1)
    throw new RangeError("maxWatchEventBytes must be a positive safe integer");
  const endpoint = normalizeEndpoint(options.endpoint);
  const request = options.fetch ?? globalThis.fetch.bind(globalThis);
  // Public operations capture this signal before an option getter can switch accounts.
  let identity = new AbortController();
  let lastCredentials: string | undefined;
  // Handles can outlive sign-out. Keep their serialized arguments and credentials
  // in the active identity only, and allow abandoned handles to be collected.
  let preparedBodies = new WeakMap<object, ReturnType<typeof body>>();

  function replaceIdentity(encoded: string | undefined, reason?: unknown) {
    const previous = identity;
    const next = new AbortController();
    identity = next;
    lastCredentials = encoded;
    preparedBodies = new WeakMap();
    // Aborting can synchronously re-enter the client through an observer.
    previous.abort(reason);
    return next.signal;
  }

  function invalidateIdentity() {
    replaceIdentity(undefined);
  }

  function currentCredentials() {
    const before = identity.signal;
    try {
      const provided = credentials?.();
      // Compare and send the same JSON snapshot. Object key order has no
      // meaning to Flower, and getters/toJSON must only run once per read.
      const snapshot = snapshotCredentials(provided);
      // A provider or toJSON hook can sign out while producing its snapshot.
      if (before.aborted) return { credential: snapshot, owner: before };
      const encoded = snapshot === undefined ? undefined : serialize(snapshot);
      const owner =
        encoded === lastCredentials ? before : replaceIdentity(encoded, credentialsChanged);
      return { credential: snapshot, owner };
    } catch (cause) {
      if (!before.aborted) replaceIdentity(undefined, credentialsUnavailable);
      throw cause;
    }
  }

  // The login can change while IndexedDB reads the saved view, including
  // when a cache-only watch has no live request to recheck the credentials.
  function canRestore(session: AbortSignal) {
    try {
      return currentCredentials().owner === session && !session.aborted;
    } catch {
      // currentCredentials already retired the old session.
      return false;
    }
  }

  function body(
    name: string,
    args: unknown,
    extra: Record<string, unknown> = {},
    { credential, owner } = currentCredentials(),
  ) {
    const payload = serialize({
      db,
      module,
      name,
      args,
      ...extra,
      ...(credential === undefined ? {} : { credentials: credential }),
    });
    return { payload, owner };
  }

  function mutationBody(name: string, args: unknown, key: string, revision: string | null) {
    const { credential, owner } = currentCredentials();
    const payload = frozenMutationBody(
      db,
      module,
      name,
      freezeArgs(args),
      key,
      revision,
      credential,
    );
    return { payload, owner };
  }

  function post(
    path: "query" | "mutate" | "mutate-entity" | "watch" | "page" | "watch-page",
    payload: string,
    signal?: AbortSignal,
    atLeast?: string,
  ) {
    return request(new URL(`v1/${path}`, endpoint), {
      method: "POST",
      headers: {
        "content-type": "application/json",
        ...(atLeast && { "x-flower-at-least": atLeast }),
        accept:
          path === "watch" || path === "watch-page" ? "text/event-stream" : "application/json",
      },
      redirect: "error",
      body: payload,
      ...(signal && { signal }),
    });
  }

  function cancelled(
    signal: AbortSignal,
    execution: "not_started" | "unknown",
    response?: Response,
  ): CallError<never> {
    return { ...transportError(signal.reason, execution, response), retryable: false };
  }

  function call<T, E>(
    path: "mutate",
    requestBody: ReturnType<typeof body>,
    signal: AbortSignal | undefined,
  ): Promise<WriteResult<T, E>>;
  function call<T, E>(
    path: "query",
    requestBody: ReturnType<typeof body>,
    signal: AbortSignal | undefined,
    atLeast?: ReturnType<typeof encodeReadBound>,
    page?: PageCallbacks,
  ): Promise<CallResult<T, E>>;
  async function call<T, E>(
    path: "query" | "mutate",
    { owner, payload }: ReturnType<typeof body>,
    signal: AbortSignal | undefined,
    atLeast?: ReturnType<typeof encodeReadBound>,
    page?: PageCallbacks,
  ): Promise<CallResult<T, E>> {
    if (owner.aborted) return { ok: false, error: identityChanged("not_started") };
    if (signal?.aborted) return { ok: false, error: cancelled(signal, "not_started") };

    const controller = new AbortController();
    let interrupt!: () => void;
    const interrupted = new Promise<never>((_, reject) => {
      interrupt = () => {
        controller.abort(owner.aborted ? owner.reason : signal?.reason);
        reject(controller.signal.reason);
      };
      owner.addEventListener("abort", interrupt, { once: true });
      signal?.addEventListener("abort", interrupt, { once: true });
    });
    let response: Response | undefined;
    async function receive(): Promise<CallResult<T, E>> {
      const reply = await post(path, payload, controller.signal, atLeast?.header);
      response = reply;
      // An injected Fetch implementation may still return a response after abort.
      if (controller.signal.aborted) {
        void reply.body?.cancel().catch(() => {});
        throw controller.signal.reason;
      }
      page?.onHeaders(reply);
      if (page && (reply.status === 401 || reply.status === 403)) {
        // A continuation denial revokes the whole assembled view. Don't wait
        // for its body or let a timeout restart the subscription.
        page.onAccessRefused();
        void reply.body?.cancel().catch(() => {});
        return {
          ok: false,
          error: {
            kind: "authorization",
            code: "access_denied",
            message: "Page access refused",
            status: reply.status,
            execution: "not_started",
            retryable: false,
          },
        };
      }
      // A stalled body must not turn a known protocol mismatch into a
      // retryable timeout on a page request.
      const incompatible = unsupportedProtocol(reply);
      if (incompatible) {
        void reply.body?.cancel().catch(() => {});
        return { ok: false, error: incompatible };
      }
      const bytes = await responseBytes(reply, controller.signal);
      let raw: string;
      try {
        raw = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
      } catch {
        return {
          ok: false,
          error: invalidResponse("Call response is not valid UTF-8", reply),
        };
      }
      const result = decodeCall<T, E>(raw, reply, path === "mutate");
      const token = result.ok ? result.readToken : result.error.readToken;
      if (token && token.database !== db) {
        return {
          ok: false,
          error: invalidResponse("Read token belongs to a different database", reply),
        };
      }
      if (result.ok && atLeast) {
        if (
          reply.headers.get("x-flower-at-least") !== atLeast.header ||
          !reply.headers.has("x-flower-read-token") ||
          !token
        ) {
          return { ok: false, error: invalidResponse("Missing causal read acknowledgment", reply) };
        }
        if (
          BigInt(token.revision) < atLeast.revision ||
          (token.group === atLeast.group && BigInt(token.position) < atLeast.position)
        ) {
          return {
            ok: false,
            error: invalidResponse("Read token is below the requested causal bound", reply),
          };
        }
      }
      return result;
    }
    try {
      const result = await Promise.race([receive(), interrupted]);
      if (!controller.signal.aborted) return result;
    } catch (cause) {
      if (!controller.signal.aborted)
        return { ok: false, error: transportError(cause, "unknown", response) };
    } finally {
      owner.removeEventListener("abort", interrupt);
      signal?.removeEventListener("abort", interrupt);
    }
    const error = owner.aborted
      ? identityChanged("unknown")
      : cancelled(controller.signal, "unknown", response);
    return { ok: false, error };
  }

  function mutationKey({ idempotencyKey = newKey() }: Pick<MutationOptions, "idempotencyKey">) {
    if (typeof idempotencyKey !== "string" || !idempotencyKey) {
      throw new TypeError("A mutation needs a nonempty string idempotency key");
    }
    return idempotencyKey;
  }

  async function deliver<T, E>(
    idempotencyKey: string,
    requestBody: ReturnType<typeof body>,
    signal: AbortSignal | undefined,
  ): Promise<MutationResult<T, E>> {
    const outcome = await call<T, E>("mutate", requestBody, signal);
    return { ...outcome, idempotencyKey };
  }

  const coordinator = !options.fetch && options.sharedWorker;
  function watchTransport<T, E>(scope: string) {
    let shared = coordinator;
    return (payload: string, signal: AbortSignal, fresh = false) => {
      const local = () => post("watch", payload, signal);
      if (!shared || fresh) return local();
      return sharedWatch<T, E>(
        shared,
        {
          type: "watch",
          scope,
          payload,
          maxWatchEventBytes,
          url: new URL("v1/watch", endpoint).href,
        },
        signal,
        local,
        () => {
          // A worker can answer the handshake but lose every watch. Keep
          // the normal backoff and credential check, then reconnect locally.
          shared = false;
        },
      );
    };
  }

  function watchPayload<T, E>(
    request: ReturnType<typeof body>,
    options: WatchObserver<T, E>,
    onAccessRefused?: () => void,
    scope = "",
  ) {
    // An offline watch can spend time opening local storage before dispatch.
    // Revalidate its captured credentials on that first request as well.
    let checkCredentials = onAccessRefused !== undefined;
    const open = watchTransport<T, E>(scope);
    return startWatch(
      (signal, fresh) => {
        if (checkCredentials) currentCredentials();
        checkCredentials = true;
        signal.throwIfAborted();
        return open(request.payload, signal, fresh);
      },
      request.owner,
      options,
      onAccessRefused,
      { maxWatchEventBytes },
    );
  }

  function verifyPageOwner(owner: AbortSignal) {
    try {
      currentCredentials();
    } catch {
      return false;
    }
    return !owner.aborted;
  }

  function readPage<T, E>(
    request: ReturnType<typeof body>,
    read: PageRead<T>,
    signal?: AbortSignal,
  ) {
    return receivePage<T, E>(
      (extra, signal) =>
        post("page", `${request.payload.slice(0, -1)},${serialize(extra).slice(1)}`, signal),
      read,
      AbortSignal.any(signal ? [request.owner, signal] : [request.owner]),
      () => verifyPageOwner(request.owner),
    );
  }

  return {
    cursorPage<K extends ListAlias<Q>>(name: K, args: NoInfer<Args<Q, K>>, options: CursorOptions) {
      type T = Row<Q[K]["result"]>;
      return readPage<CursorPage<T>, Q[K]["errors"]>(
        body(name, args),
        cursorRead<T>(options),
        options.signal,
      );
    },
    numberedPage<K extends ListAlias<Q>>(
      name: K,
      args: NoInfer<Args<Q, K>>,
      options: NumberedOptions,
    ) {
      type T = Row<Q[K]["result"]>;
      return readPage<NumberedPage<T>, Q[K]["errors"]>(
        body(name, args),
        numberedRead<T>(options),
        options.signal,
      );
    },
    watchPage<K extends ListAlias<Q>>(
      name: K,
      args: NoInfer<Args<Q, K>>,
      options: NumberedOptions,
      observe: (state: PageState<Row<Q[K]["result"]>, Q[K]["errors"]>) => void,
    ) {
      const prepared = body(name, args);
      return navigate<Row<Q[K]["result"]>, Q[K]["errors"]>(
        (page, size, signal) => {
          currentCredentials();
          signal.throwIfAborted();
          prepared.owner.throwIfAborted();
          const extra = serialize({
            mode: "numbered",
            page,
            page_size: size,
            deltas: false,
          });
          return post("watch-page", `${prepared.payload.slice(0, -1)},${extra.slice(1)}`, signal);
        },
        prepared.owner,
        options,
        () => verifyPageOwner(prepared.owner),
        observe,
      );
    },
    exportSql<K extends ListAlias<Q>>(
      name: K,
      args: NoInfer<Args<Q, K>>,
      options: ExportOptions<Row<Q[K]["result"]>>,
    ) {
      const prepared = body(name, args);
      const source = options.signal;
      const signal = AbortSignal.any(source ? [source, prepared.owner] : [prepared.owner]);
      const size = pageSize(options.pageSize);
      type T = Row<Q[K]["result"]>;
      return exportPages<T, Q[K]["errors"]>(
        (cursor) =>
          readPage<CursorPage<T>, Q[K]["errors"]>(
            prepared,
            cursorRead<T>({ mode: "export", pageSize: size, ...(cursor !== null && { cursor }) }),
            signal,
          ),
        signal,
        options,
        () => verifyPageOwner(prepared.owner),
      );
    },
    invalidateIdentity,
    watch<K extends Alias<Q>>(
      name: K,
      args: NoInfer<Args<Q, K>>,
      options: WatchOptions<Q[K]["result"], Q[K]["errors"]>,
    ) {
      const owner = identity.signal;
      const signal = options.signal;
      if (signal?.aborted || owner.aborted) return { latest: undefined, cancel() {} };
      const request = body(name, args, { deltas: false });
      return watchPayload<Q[K]["result"], Q[K]["errors"]>(request, {
        ...(signal && { signal }),
        onSnapshot: (snapshot) => options.onSnapshot(snapshot),
        onError: (error, reconnecting) => options.onError?.(error, reconnecting),
      });
    },
    watchOffline<K extends Alias<Q>>(
      name: K,
      args: NoInfer<Args<Q, K>>,
      options: OfflineWatchOptions<Q[K]["result"], Q[K]["errors"]>,
    ) {
      const owner = identity.signal;
      const signal = options.signal;
      if (signal?.aborted) return { latest: undefined, cancel() {} };
      const scope = scopeKey(endpoint, db, module, options.scope);
      // A scope accessor can sign out or close the view while supplying its address.
      if (owner.aborted || signal?.aborted) return { latest: undefined, cancel() {} };
      const request = body(name, args, { deltas: false });
      const key = viewKey(options.version, name, request.payload);
      return startOfflineWatch<Q[K]["result"], Q[K]["errors"]>(
        scope,
        key,
        request.owner,
        canRestore,
        (observer, onAccessRefused, behindView) =>
          watchPayload(request, { ...observer, behindView }, onAccessRefused, scope),
        options,
        signal,
      );
    },
    watchOfflinePages<K extends Alias<Q>, T>(
      name: K,
      firstPage: () => NoInfer<Args<Q, K>>,
      options: OfflinePageOptions<Q[K]["result"], Args<Q, K>, T, Q[K]["errors"]>,
    ) {
      const owner = identity.signal;
      const { signal } = options;
      const scope = scopeKey(endpoint, db, module, options.scope);
      if (owner.aborted || signal?.aborted)
        return {
          latest: undefined,
          cancel() {},
          isSaved: async () => false,
        };
      const { owner: session, credential } = currentCredentials();
      const cacheOnly = options.requireCredentials && credential == null;
      const key = viewKey(options.version, name, serialize({ args: options.cacheArgs }));
      return startOfflineWatch<T, Q[K]["errors"]>(
        scope,
        key,
        session,
        canRestore,
        (observer, denied, behindView) => {
          if (cacheOnly) return { latest: undefined, cancel() {} };
          const open = watchTransport<Q[K]["result"], Q[K]["errors"]>(scope);
          const fresh = options.fresh;
          return watchPages<Q[K]["result"], Args<Q, K>, T, Q[K]["errors"]>(
            (page, retryFresh) =>
              startWatch(
                (signal) => {
                  // Rebuild the first-page guard on every SSE reconnect, even
                  // when the original request predated the first saved view.
                  const { payload } = body(name, firstPage(), { deltas: false });
                  signal.throwIfAborted();
                  return open(payload, signal, fresh || retryFresh);
                },
                session,
                page,
                denied,
                {
                  retryDelayMs: options.retryDelayMs,
                  maxRetryDelayMs: options.maxRetryDelayMs,
                  maxWatchEventBytes,
                },
              ),
            (next, signal, onHeaders) =>
              call<Q[K]["result"], Q[K]["errors"]>("query", body(name, next), signal, undefined, {
                onHeaders,
                onAccessRefused: denied,
              }),
            options,
            observer,
            behindView,
          );
        },
        options,
        signal,
      );
    },
    invalidateOfflineScope(scope: OfflineScope) {
      return invalidateOfflineScope(scopeKey(endpoint, db, module, scope));
    },
    async queryWithCredentials<K extends Alias<Q>>(
      name: K,
      args: NoInfer<Args<Q, K>>,
      signal: AbortSignal,
    ): Promise<CallResult<Q[K]["result"], Q[K]["errors"]>> {
      if (signal.aborted) return { ok: false, error: cancelled(signal, "not_started") };
      // Check the same snapshot that goes on the wire, even for a rotating provider.
      const session = currentCredentials();
      if (session.credential == null) return { ok: false, error: unavailableCredentialsError() };
      return call("query", body(name, args, {}, session), signal);
    },
    async query<K extends Alias<Q>>(
      name: K,
      args: NoInfer<Args<Q, K>>,
      options: QueryOptions = {},
    ): Promise<CallResult<Q[K]["result"], Q[K]["errors"]>> {
      const owner = identity.signal;
      const signal = options.signal;
      if (signal?.aborted) return { ok: false, error: cancelled(signal, "not_started") };
      const token = options.atLeast;
      const atLeast = token === undefined ? undefined : encodeReadBound(token, db);
      if (owner.aborted) return { ok: false, error: identityChanged("not_started") };
      return call<Q[K]["result"], Q[K]["errors"]>("query", body(name, args), signal, atLeast);
    },
    prepareMutation<K extends Alias<M>>(
      name: K,
      args: NoInfer<Args<M, K>>,
      options: Omit<MutationOptions, "signal"> = {},
    ): PreparedMutation<M[K]["result"], M[K]["errors"]> {
      const owner = identity.signal;
      const idempotencyKey = mutationKey(options);
      const handle: PreparedMutation<M[K]["result"], M[K]["errors"]> = {
        idempotencyKey,
        async send(options: RequestOptions = {}) {
          const signal = options.signal;
          if (!signal?.aborted && preparedBodies.has(handle)) currentCredentials();
          const intent = preparedBodies.get(handle);
          if (!intent) return { ok: false, idempotencyKey, error: identityChanged("not_started") };
          return deliver<M[K]["result"], M[K]["errors"]>(idempotencyKey, intent, signal);
        },
      };
      const revision = encodeExpectedRevision(options.expectedRevision);
      if (!owner.aborted) {
        const intent = mutationBody(name, args, idempotencyKey, revision);
        if (!intent.owner.aborted) preparedBodies.set(handle, intent);
      }
      return Object.freeze(handle);
    },
    async mutate<K extends Alias<M>>(
      name: K,
      args: NoInfer<Args<M, K>>,
      options: MutationOptions = {},
    ): Promise<MutationResult<M[K]["result"], M[K]["errors"]>> {
      const owner = identity.signal;
      const idempotencyKey = mutationKey(options);
      const signal = options.signal;
      if (signal?.aborted) {
        return { ok: false, idempotencyKey, error: cancelled(signal, "not_started") };
      }
      const revision = encodeExpectedRevision(options.expectedRevision);
      if (owner.aborted)
        return { ok: false, idempotencyKey, error: identityChanged("not_started") };
      const intent = mutationBody(name, args, idempotencyKey, revision);
      return deliver<M[K]["result"], M[K]["errors"]>(idempotencyKey, intent, signal);
    },
  };
}
