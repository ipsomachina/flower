import { normalizeEndpoint } from "./endpoint.js";
import {
  checkedEntityVersion,
  checkPreparedGuards,
  type EntityVersion,
  encodeExpectedRevision,
  freezeArgs,
  frozenMutationBody,
  type Json,
  serialize,
  snapshotCredentials,
} from "./json.js";
import { type OfflineScope, scopeKey, viewKey } from "./offline-key.js";
import {
  invalidateOfflineScope,
  type OfflineSubscription,
  type OfflineWatchOptions,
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
  transportError,
  type WriteResult,
} from "./protocol.js";
import {
  credentialsChanged,
  credentialsUnavailable,
  startWatch,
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
  fetch?: typeof globalThis.fetch;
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
  /** Compare the version of the entity selected by the mutation handler. */
  expectedEntityVersion?: EntityVersion;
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
  const { db, module, credentials } = options;
  const endpoint = normalizeEndpoint(options.endpoint);
  const request = options.fetch ?? globalThis.fetch.bind(globalThis);
  // Public operations capture this signal before an option getter can switch accounts.
  let identity = new AbortController();
  let lastCredentials: string | undefined;
  // Handles can outlive sign-out. Keep their serialized arguments and credentials
  // in the active identity only, and allow abandoned handles to be collected.
  let preparedBodies = new WeakMap<object, ReturnType<typeof mutationBody>>();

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

  function body(name: string, args: unknown, extra: Record<string, unknown> = {}) {
    const { credential, owner } = currentCredentials();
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

  function mutationBody(
    name: string,
    args: unknown,
    key: string,
    revision: string | null,
    version: EntityVersion | undefined,
  ) {
    const { credential, owner } = currentCredentials();
    const payload = frozenMutationBody(
      db,
      module,
      name,
      freezeArgs(args),
      key,
      revision,
      credential,
      version,
    );
    return {
      payload,
      owner,
      path: version === undefined ? ("mutate" as const) : ("mutate-entity" as const),
    };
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
    path: "mutate" | "mutate-entity",
    requestBody: ReturnType<typeof body>,
    signal: AbortSignal | undefined,
  ): Promise<WriteResult<T, E>>;
  function call<T, E>(
    path: "query",
    requestBody: ReturnType<typeof body>,
    signal: AbortSignal | undefined,
    atLeast?: ReturnType<typeof encodeReadBound>,
  ): Promise<CallResult<T, E>>;
  async function call<T, E>(
    path: "query" | "mutate" | "mutate-entity",
    { owner, payload }: ReturnType<typeof body>,
    signal: AbortSignal | undefined,
    atLeast?: ReturnType<typeof encodeReadBound>,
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
      // Tie body consumption to the same signal even for injected response streams.
      const bytes = reply.body
        ? await new Response(
            reply.body.pipeThrough(new TransformStream(), { signal: controller.signal }),
          ).arrayBuffer()
        : new ArrayBuffer(0);
      let raw: string;
      try {
        raw = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
      } catch {
        return {
          ok: false,
          error: invalidResponse("Call response is not valid UTF-8", reply),
        };
      }
      const result = decodeCall<T, E>(raw, reply, path !== "query", path === "mutate-entity");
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

  function mutationKey(idempotencyKey = newKey()) {
    if (typeof idempotencyKey !== "string" || !idempotencyKey) {
      throw new TypeError("A mutation needs a nonempty string idempotency key");
    }
    return idempotencyKey;
  }

  async function deliver<T, E>(
    idempotencyKey: string,
    requestBody: ReturnType<typeof mutationBody>,
    signal: AbortSignal | undefined,
  ): Promise<MutationResult<T, E>> {
    const outcome = await call<T, E>(requestBody.path, requestBody, signal);
    return { ...outcome, idempotencyKey };
  }

  function watchPayload<T, E>(
    request: ReturnType<typeof body>,
    options: WatchOptions<T, E>,
    onAccessRefused?: () => void,
    source: AbortSignal | null = options.signal ?? null,
  ) {
    // An offline watch can spend time opening local storage before dispatch.
    // Revalidate its captured credentials on that first request as well.
    let checkCredentials = onAccessRefused !== undefined;
    return startWatch(
      (signal, deltas) => {
        if (checkCredentials) currentCredentials();
        checkCredentials = true;
        signal.throwIfAborted();
        return post(
          "watch",
          `${request.payload.slice(0, -1)},"deltas":${deltas},"watch_envelope":2}`,
          signal,
        );
      },
      request.owner,
      options,
      { onAccessRefused, source },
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
        (page, size, deltas, signal) => {
          currentCredentials();
          signal.throwIfAborted();
          prepared.owner.throwIfAborted();
          const extra = serialize({
            mode: "numbered",
            page,
            page_size: size,
            deltas,
            watch_envelope: 2,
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
      const request = body(name, args);
      return watchPayload<Q[K]["result"], Q[K]["errors"]>(
        request,
        options,
        undefined,
        signal ?? null,
      );
    },
    watchOffline<K extends Alias<Q>>(
      name: K,
      args: NoInfer<Args<Q, K>>,
      options: OfflineWatchOptions<Q[K]["result"], Q[K]["errors"]>,
    ) {
      const owner = identity.signal;
      const signal = options.signal;
      if (signal?.aborted) return { latest: undefined, cancel() {} };
      const deltas = options.deltas === true;
      const scope = scopeKey(endpoint, db, module, options.scope);
      // A scope accessor can sign out or close the view while supplying its address.
      if (owner.aborted || signal?.aborted) return { latest: undefined, cancel() {} };
      const request = body(name, args);
      const key = viewKey(options.version, name, request.payload);
      return startOfflineWatch<Q[K]["result"], Q[K]["errors"]>(
        scope,
        key,
        request.owner,
        (observer, onAccessRefused) =>
          watchPayload(request, { ...observer, deltas }, onAccessRefused),
        options,
        signal,
      );
    },
    invalidateOfflineScope(scope: OfflineScope) {
      return invalidateOfflineScope(scopeKey(endpoint, db, module, scope));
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
      const suppliedKey = options.idempotencyKey;
      const idempotencyKey = mutationKey(suppliedKey);
      const revision = encodeExpectedRevision(options.expectedRevision);
      const version = checkedEntityVersion(options.expectedEntityVersion);
      checkPreparedGuards(revision, version);
      // A prepared handle can be retried after a lost response. Only a replay
      // receipt can make a later rejection evidence about the first delivery.
      let mayHaveExecuted = suppliedKey !== undefined && version !== undefined;
      let inFlight = 0;
      const handle: PreparedMutation<M[K]["result"], M[K]["errors"]> = {
        idempotencyKey,
        async send(options: RequestOptions = {}) {
          const signal = options.signal;
          if (!signal?.aborted && preparedBodies.has(handle)) currentCredentials();
          const intent = preparedBodies.get(handle);
          if (!intent)
            return {
              ok: false,
              idempotencyKey,
              error: identityChanged(mayHaveExecuted || inFlight ? "unknown" : "not_started"),
            };
          if (intent.path === "mutate")
            return deliver<M[K]["result"], M[K]["errors"]>(idempotencyKey, intent, signal);
          const previouslyUncertain = mayHaveExecuted || inFlight > 0;
          ++inFlight;
          try {
            const result = await deliver<M[K]["result"], M[K]["errors"]>(
              idempotencyKey,
              intent,
              signal,
            );
            if (!result.ok && (previouslyUncertain || mayHaveExecuted || inFlight > 1)) {
              const error = result.error;
              const replay =
                error.duplicate &&
                (error.kind === "entity-conflict"
                  ? error.receiptRecorded
                  : error.kind === "business" && error.revision != null && error.position != null);
              if (replay) {
                mayHaveExecuted = true;
                return result;
              }
              mayHaveExecuted = true;
              if (result.error.kind === "entity-conflict" || result.error.kind === "business")
                return {
                  ok: false,
                  idempotencyKey,
                  error: {
                    kind: "unconfirmed",
                    code: "outcome_unavailable",
                    message: "Original save outcome unavailable",
                    execution: "unknown",
                    retryable: false,
                  },
                };
              return { ...result, error: { ...result.error, execution: "unknown" } };
            }
            mayHaveExecuted = result.ok || result.error.execution !== "not_started";
            return result;
          } finally {
            --inFlight;
          }
        },
      };
      if (!owner.aborted) {
        const intent = mutationBody(name, args, idempotencyKey, revision, version);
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
      const idempotencyKey = mutationKey(options.idempotencyKey);
      const signal = options.signal;
      if (signal?.aborted) {
        return { ok: false, idempotencyKey, error: cancelled(signal, "not_started") };
      }
      const revision = encodeExpectedRevision(options.expectedRevision);
      const version = checkedEntityVersion(options.expectedEntityVersion);
      if (owner.aborted)
        return { ok: false, idempotencyKey, error: identityChanged("not_started") };
      const intent = mutationBody(name, args, idempotencyKey, revision, version);
      return deliver<M[K]["result"], M[K]["errors"]>(idempotencyKey, intent, signal);
    },
  };
}
