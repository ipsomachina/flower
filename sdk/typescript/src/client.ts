import {
  type CallError,
  type CallResult,
  decodeCall,
  hasUnpairedSurrogate,
  invalidResponse,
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

/** JSON carried by the module's authorization hook. Omit credentials for anonymous calls. */
export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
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

export interface MutationOptions extends RequestOptions {
  idempotencyKey?: string;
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
type Contract<C> = { [K in keyof C]: Method };
type Alias<C> = Extract<keyof C, string>;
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
type Args<C extends Contract<C>, K extends Alias<C>> = {
  [P in K]: (args: WireArgs<C[P]["args"], C[K]["args"]>) => void;
}[K] extends (args: infer A) => void
  ? A
  : never;

export interface FlowerClient<Q extends Contract<Q>, M extends Contract<M>> {
  /** Cancel pending requests, clear watches and retire prepared intents when switching accounts. */
  invalidateIdentity(): void;
  watch<K extends Alias<Q>>(
    name: K,
    args: NoInfer<Args<Q, K>>,
    options: WatchOptions<Q[K]["result"], Q[K]["errors"]>,
  ): WatchSubscription<Q[K]["result"]>;
  query<K extends Alias<Q>>(
    name: K,
    args: NoInfer<Args<Q, K>>,
    options?: RequestOptions,
  ): Promise<CallResult<Q[K]["result"], Q[K]["errors"]>>;
  mutate<K extends Alias<M>>(
    name: K,
    args: NoInfer<Args<M, K>>,
    options?: MutationOptions,
  ): Promise<MutationResult<M[K]["result"], M[K]["errors"]>>;
  prepareMutation<K extends Alias<M>>(
    name: K,
    args: NoInfer<Args<M, K>>,
    options?: Pick<MutationOptions, "idempotencyKey">,
  ): PreparedMutation<M[K]["result"], M[K]["errors"]>;
}

// Plain records can come from another window or customize Symbol.toStringTag.
// Ordinary data classes and explicit toJSON methods can also supply wire values.
function isJsonRecord(value: object): boolean {
  const prototype = Object.getPrototypeOf(value);
  return (
    prototype === null ||
    Object.getPrototypeOf(prototype) === null ||
    Object.prototype.toString.call(value) === "[object Object]"
  );
}

// Reject inputs that JSON.stringify would silently replace or drop.
// Optional members can be omitted. An explicit JSON null travels unchanged.
function serialize(value: unknown): string {
  const rawJSON = (JSON as JSON & { rawJSON?: (text: string) => unknown }).rawJSON;
  let markedNegativeZero = false;
  const wire = JSON.stringify(value, (key, member: unknown) => {
    if (
      hasUnpairedSurrogate(key) ||
      (typeof member === "string" && hasUnpairedSurrogate(member)) ||
      member === undefined ||
      typeof member === "function" ||
      typeof member === "symbol" ||
      (typeof member === "number" && !Number.isFinite(member)) ||
      (member !== null &&
        typeof member === "object" &&
        !Array.isArray(member) &&
        !isJsonRecord(member))
    ) {
      throw new TypeError(`Expected a JSON value at ${key || "the root"}`);
    }
    if (Object.is(member, -0)) {
      if (rawJSON) return rawJSON("-0");
      // A lone surrogate cannot occur in a validated key or string value.
      // Use its quoted JSON token as a placeholder on older Fetch runtimes.
      markedNegativeZero = true;
      return "\ud800";
    }
    return member;
  });
  return markedNegativeZero ? wire.replaceAll('"\\ud800"', "-0") : wire;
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
  const endpoint = new URL(options.endpoint);
  if (
    !["http:", "https:"].includes(endpoint.protocol) ||
    endpoint.username ||
    endpoint.password ||
    endpoint.search ||
    endpoint.hash
  ) {
    throw new TypeError("Expected an HTTP(S) endpoint without user info, query or fragment");
  }
  if (!endpoint.pathname.endsWith("/")) endpoint.pathname += "/";
  const request = options.fetch ?? globalThis.fetch.bind(globalThis);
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
      const snapshot: Json | undefined =
        provided === undefined
          ? undefined
          : JSON.parse(serialize(provided), (_key, value: Json) => {
              if (value === null || typeof value !== "object" || Array.isArray(value)) return value;
              return Object.fromEntries(
                Object.keys(value)
                  .sort()
                  .map((key) => [key, value[key]]),
              );
            });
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

  function post(path: "query" | "mutate" | "watch", payload: string, signal?: AbortSignal) {
    return request(new URL(`v1/${path}`, endpoint), {
      method: "POST",
      headers: {
        "content-type": "application/json",
        accept: path === "watch" ? "text/event-stream" : "application/json",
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

  function identityChanged(execution: "not_started" | "unknown"): CallError<never> {
    return {
      kind: "authorization",
      code: "client_identity_changed",
      message: "This request belongs to a previous credential context",
      execution,
      retryable: false,
    };
  }

  function call<T, E>(
    path: "mutate",
    requestBody: ReturnType<typeof body>,
    options: RequestOptions,
  ): Promise<WriteResult<T, E>>;
  function call<T, E>(
    path: "query",
    requestBody: ReturnType<typeof body>,
    options: RequestOptions,
  ): Promise<CallResult<T, E>>;
  async function call<T, E>(
    path: "query" | "mutate",
    { owner, payload }: ReturnType<typeof body>,
    { signal }: RequestOptions,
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
    async function receive() {
      const reply = await post(path, payload, controller.signal);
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
          ok: false as const,
          error: invalidResponse("Call response is not valid UTF-8", reply),
        };
      }
      const result = decodeCall<T, E>(raw, reply, path === "mutate");
      const token = result.ok ? result.readToken : result.error.readToken;
      if (token && token.database !== db) {
        return {
          ok: false as const,
          error: invalidResponse("Read token belongs to a different database", reply),
        };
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
    options: RequestOptions,
  ): Promise<MutationResult<T, E>> {
    const outcome = await call<T, E>("mutate", requestBody, options);
    return { ...outcome, idempotencyKey };
  }

  return {
    invalidateIdentity,
    watch<K extends Alias<Q>>(
      name: K,
      args: NoInfer<Args<Q, K>>,
      options: WatchOptions<Q[K]["result"], Q[K]["errors"]>,
    ) {
      if (options.signal?.aborted) return { latest: undefined, cancel() {} };
      const { payload, owner } = body(name, args, { deltas: false });
      let first = true;
      return startWatch(
        (signal) => {
          // The first request already captured its credentials. Never continue a
          // subscription in a new identity, even after a disconnected interval.
          if (!first) currentCredentials();
          first = false;
          signal.throwIfAborted();
          return post("watch", payload, signal);
        },
        owner,
        options,
      );
    },
    async query<K extends Alias<Q>>(
      name: K,
      args: NoInfer<Args<Q, K>>,
      options: RequestOptions = {},
    ): Promise<CallResult<Q[K]["result"], Q[K]["errors"]>> {
      if (options.signal?.aborted)
        return { ok: false, error: cancelled(options.signal, "not_started") };
      return call<Q[K]["result"], Q[K]["errors"]>("query", body(name, args), options);
    },
    prepareMutation<K extends Alias<M>>(
      name: K,
      args: NoInfer<Args<M, K>>,
      options: Pick<MutationOptions, "idempotencyKey"> = {},
    ): PreparedMutation<M[K]["result"], M[K]["errors"]> {
      const idempotencyKey = mutationKey(options);
      const handle: PreparedMutation<M[K]["result"], M[K]["errors"]> = {
        idempotencyKey,
        async send(options: RequestOptions = {}) {
          if (!options.signal?.aborted && preparedBodies.has(handle)) currentCredentials();
          const intent = preparedBodies.get(handle);
          if (!intent) return { ok: false, idempotencyKey, error: identityChanged("not_started") };
          return deliver<M[K]["result"], M[K]["errors"]>(idempotencyKey, intent, options);
        },
      };
      const intent = body(name, args, { idempotency_key: idempotencyKey });
      if (!intent.owner.aborted) preparedBodies.set(handle, intent);
      return Object.freeze(handle);
    },
    async mutate<K extends Alias<M>>(
      name: K,
      args: NoInfer<Args<M, K>>,
      options: MutationOptions = {},
    ): Promise<MutationResult<M[K]["result"], M[K]["errors"]>> {
      const idempotencyKey = mutationKey(options);
      if (options.signal?.aborted) {
        return { ok: false, idempotencyKey, error: cancelled(options.signal, "not_started") };
      }
      const intent = body(name, args, { idempotency_key: idempotencyKey });
      return deliver<M[K]["result"], M[K]["errors"]>(idempotencyKey, intent, options);
    },
  };
}
