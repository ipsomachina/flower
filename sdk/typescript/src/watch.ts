import type { Json } from "./json.js";
import {
  type CallError,
  counter,
  decodeCall,
  decodeFailure,
  invalidResponse,
  parseWireObject,
  transportError,
  watchHistory,
} from "./protocol.js";
import { InvalidEventStream, MAX_EVENT_BYTES, readErrorText, readEvents } from "./sse.js";
import { applyWatchPatch, materializedBytes, patchSizeBound } from "./watch-patch.js";

export const credentialsChanged = Symbol("credentialsChanged");
export const credentialsUnavailable = Symbol("credentialsUnavailable");

export interface WatchSnapshot<T> {
  readonly value: T;
  readonly revision: bigint;
  readonly id?: bigint;
  readonly history?: { readonly group: string; readonly incarnation: string } | null;
  /** The first full value on this connection or in a newly established history. */
  readonly reset: boolean;
}

export interface WatchOptions<T, E> {
  /** Accept connection-local patches. Callbacks always receive complete values. Defaults to false. */
  deltas?: boolean;
  onSnapshot: (snapshot: WatchSnapshot<T>) => void;
  onError?: (error: CallError<E>, reconnecting: boolean) => void;
  signal?: AbortSignal;
}

export interface WatchSubscription<T> {
  readonly latest: WatchSnapshot<T> | undefined;
  cancel(): void;
}

// The host emits this 503 when reauthorization changes an existing stream's principal.
// Application errors and authorization hooks are free to choose their own error codes.
export function isWatchScopeChanged<E>(error: CallError<E>): boolean {
  return error.origin === "host" && error.status === 503 && error.code === "watch_scope_changed";
}

function snapshot<T>(text: string, reset: boolean, strict: boolean): WatchSnapshot<T> {
  const body = parseWireObject(text, "snapshot");
  if (!Object.hasOwn(body, "value")) throw new TypeError("Watch snapshot has no value");
  return {
    value: body.value as T,
    revision: counter(body, "revision"),
    ...((strict || Object.hasOwn(body, "id")) && { id: counter(body, "id") }),
    ...((strict || Object.hasOwn(body, "history")) && { history: watchHistory(body.history) }),
    reset,
  };
}

// Before the problem extension, SSE failures carried only a code and a message.
function legacyWatchStatus(code: unknown): number {
  switch (code) {
    case "unauthorized":
    case "forbidden":
    case "ACCESS_DENIED":
      return 403;
    case "shutdown":
    case "forward":
    case "overloaded":
    case "watch_scope_changed":
    case "quorum":
    case "partition_moving":
      return 503;
    default:
      return 500;
  }
}

function eventError<E>(text: string, headers: Headers, strict: boolean): CallError<E> {
  const body = parseWireObject(text);
  if ((strict || Object.hasOwn(body, "ok")) && body.ok !== false) {
    throw new TypeError("Invalid watch error discriminator");
  }
  if (!strict && !Object.hasOwn(body, "problem")) {
    return decodeFailure<E>(body, { status: legacyWatchStatus(body.code), headers });
  }
  const problem = body.problem;
  if (
    (strict && typeof body.message !== "string") ||
    !problem ||
    typeof problem !== "object" ||
    !("status" in problem) ||
    typeof problem.status !== "number"
  ) {
    throw new TypeError("Invalid watch error envelope");
  }
  return decodeFailure<E>(body, { status: problem.status, headers });
}

async function consume<T, E>(
  response: Response,
  signal: AbortSignal,
  deltas: boolean,
  clearView: () => void,
  deliver: (update: WatchSnapshot<T>, patched: boolean) => void,
  onHeartbeat?: () => void,
): Promise<CallError<E> | { gap: CallError<E> }> {
  try {
    if (typeof response?.status !== "number" || typeof response.headers?.get !== "function") {
      return invalidResponse("Watch fetch did not return an HTTP response");
    }
    const version = response.headers.get("x-flower-protocol-version");
    if (version !== null && version !== "1") {
      void response.body?.cancel().catch(() => {});
      return invalidResponse(`Unsupported protocol version ${version}`, response);
    }
    if (response.status !== 200) {
      const text = await readErrorText(response.body, signal);
      const result = decodeCall<never, E>(text, response, false);
      if (!result.ok) return result.error;
      return invalidResponse("Watch refused with a success envelope", response);
    }
    // A quoted MIME parameter can itself contain a semicolon.
    const [contentType, ...parameters] =
      response.headers.get("content-type")?.match(/(?:[^;"]|"(?:\\.|[^"\\])*")+/g) ?? [];
    if (contentType?.trim().toLowerCase() !== "text/event-stream" || !response.body) {
      void response.body?.cancel().catch(() => {});
      return invalidResponse("Watch requires a text/event-stream body", response);
    }
    const envelopes = parameters.filter((param) => /^\s*flower-envelope\s*(?:=|$)/i.test(param));
    if (
      envelopes.length > 1 ||
      (envelopes[0] !== undefined && !/^\s*flower-envelope\s*=\s*(?:2|"2")\s*$/i.test(envelopes[0]))
    ) {
      void response.body.cancel().catch(() => {});
      return invalidResponse("Unsupported watch envelope", response);
    }
    const strict = envelopes.length === 1 || deltas;
    let first = true;
    let baseline: WatchSnapshot<T> | undefined;
    let byteBound = 0;
    let group: string | undefined;
    let incarnation: string | undefined;
    for await (const frame of readEvents(response.body, signal, onHeartbeat)) {
      let update: WatchSnapshot<T>;
      try {
        switch (frame.type) {
          case "error":
            return eventError<E>(frame.data, response.headers, strict);
          case "patch":
            if (!deltas)
              return invalidResponse("Unexpected patch on a snapshot-only watch", response);
            update = applyWatchPatch(frame.data, baseline);
            byteBound += patchSizeBound(frame.data);
            if (byteBound > MAX_EVENT_BYTES) {
              byteBound = materializedBytes(update.value as Json);
              if (byteBound > MAX_EVENT_BYTES)
                throw new TypeError("Patched watch result exceeds 16 MiB");
            }
            break;
          case "reset":
            if (strict) continue; // Only the snapshot-only v1 stream defines reset.
            update = snapshot<T>(frame.data, true, false);
            break;
          case "snapshot":
            update = snapshot<T>(frame.data, first, strict);
            if (deltas) byteBound = Math.min(MAX_EVENT_BYTES, patchSizeBound(frame.data));
            break;
          default:
            continue; // Ignore future SSE event types.
        }
        const current = update.history;
        if (current?.group !== group || current?.incarnation !== incarnation) {
          update = { ...update, reset: true };
          group = current?.group;
          incarnation = current?.incarnation;
        }
        first = false;
        // The app may mutate every field of its callback argument. Keep exactly
        // one private tree on a delta stream and copy once at delivery.
        baseline = deltas ? update : undefined;
        if (baseline) update = structuredClone(update);
      } catch (cause) {
        // A malformed terminal refusal cannot establish continued access.
        if (strict && frame.type === "error") clearView();
        const error = invalidResponse(
          cause instanceof Error ? cause.message : "Invalid watch event",
          response,
        );
        return deltas && frame.type === "patch" ? { gap: { ...error, retryable: true } } : error;
      }
      deliver(update, frame.type === "patch");
    }
    return transportError(new Error("Watch stream ended"), "unknown", response);
  } catch (cause) {
    if (cause instanceof InvalidEventStream) {
      const error = invalidResponse(cause.message, response);
      // A broken SSE block can hide a patch before its event type is decoded.
      // Refusal bodies and snapshot-only streams keep their terminal semantics.
      return deltas && response.status === 200 ? { gap: { ...error, retryable: true } } : error;
    }
    return transportError(cause, "unknown", response);
  }
}

function pause(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) {
      resolve();
      return;
    }
    const done = () => {
      clearTimeout(timer);
      signal.removeEventListener("abort", done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    signal.addEventListener("abort", done, { once: true });
  });
}

const MAX_GAPS = 3; // Same downgrade threshold as the Rust client.
const INITIAL_DELAY = 250;
const MAX_DELAY = 10_000;

/** End the attempt at its deadline even when an injected fetch settles late.
 * A late successful response still owns a body that must be closed. */
export function waitForHeaders(pending: Promise<Response>, request: AbortController) {
  const { signal } = request;
  return new Promise<Response>((resolve, reject) => {
    const timer = setTimeout(() => {
      request.abort(new Error("No watch response headers within 20 seconds"));
    }, 20_000);
    function aborted() {
      clearTimeout(timer);
      reject(signal.reason);
    }
    if (signal.aborted) aborted();
    else signal.addEventListener("abort", aborted, { once: true });

    async function receive() {
      try {
        const reply = await pending;
        if (signal.aborted) {
          void reply?.body?.cancel().catch(() => {});
        } else {
          resolve(reply);
        }
      } catch (cause) {
        reject(cause);
      } finally {
        clearTimeout(timer);
        signal.removeEventListener("abort", aborted);
      }
    }
    void receive();
  });
}

export function unavailableCredentialsError(): CallError<never> {
  return {
    kind: "authorization",
    code: "client_credentials_unavailable",
    message: "Application credentials are unavailable",
    execution: "not_started",
    retryable: false,
  };
}

// A private dependent signal follows an abort even when a listener consumes the source event.
export function dependentSignal(source: AbortSignal): AbortSignal {
  return AbortSignal.any([source]);
}

interface WatchLifecycle {
  // Page observers receive disposable screen models and expose no latest-value getter.
  retainLatest?: boolean;
  source?: AbortSignal | null;
  onAccessRefused?: (() => void) | undefined;
  onHeartbeat?: () => void;
}

export function startWatch<T, E>(
  open: (signal: AbortSignal, deltas: boolean) => Promise<Response>,
  identity: AbortSignal,
  options: WatchOptions<T, E>,
  {
    onAccessRefused,
    source = options.signal ?? null,
    onHeartbeat,
    retainLatest = true,
  }: WatchLifecycle = {},
): WatchSubscription<T> {
  let deltas = options.deltas === true;
  let latest: WatchSnapshot<T> | undefined;
  let observer: WatchOptions<T, E> | undefined = options;
  let connect: typeof open | undefined = open;
  const external = source && dependentSignal(source);
  const controller = new AbortController();
  const { signal } = controller;

  function cancel() {
    latest = undefined;
    observer = undefined;
    connect = undefined;
    onAccessRefused = undefined;
    onHeartbeat = undefined;
    identity.removeEventListener("abort", retire);
    external?.removeEventListener("abort", cancel);
    controller.abort();
  }

  // Surface observer exceptions to the application, outside transport retry.
  function notify<Args extends unknown[]>(
    select: (listener: WatchOptions<T, E>) => ((...args: Args) => void) | undefined,
    ...args: Args
  ) {
    const listener = observer;
    if (!listener) return;
    try {
      const callback = select(listener);
      // Selecting a callback may itself cancel the watch or retire its owner.
      if (observer === listener && callback != null) Reflect.apply(callback, listener, args);
    } catch (cause) {
      cancel();
      queueMicrotask(() => {
        throw cause;
      });
    }
  }

  function retire() {
    const unavailable = identity.reason === credentialsUnavailable;
    if (
      (unavailable || identity.reason === credentialsChanged) &&
      !signal.aborted &&
      !external?.aborted
    ) {
      latest = undefined;
      const error: CallError<never> = unavailable
        ? unavailableCredentialsError()
        : {
            kind: "authorization",
            code: "client_identity_changed",
            message: "This watch belongs to a previous credential context",
            execution: "not_started",
            retryable: false,
          };
      notify((listener) => listener.onError, error, false);
    }
    cancel();
  }

  async function run() {
    let delay = INITIAL_DELAY;
    let gaps = 0;
    while (!signal.aborted && connect) {
      let error: CallError<E>;
      // Fetch can hang before a response body exists. Flower's native client
      // bounds this part of each attempt separately from the stream heartbeat.
      const request = new AbortController();
      const abort = () => request.abort(signal.reason);
      signal.addEventListener("abort", abort, { once: true });
      try {
        // The fetcher receives a dependent signal. Its event handlers cannot
        // intercept cancellation of the header wait or the SDK's body reader.
        const response = await waitForHeaders(
          connect(dependentSignal(request.signal), deltas),
          request,
        );
        if (request.signal.aborted) {
          void response?.body?.cancel().catch(() => {});
          throw request.signal.reason;
        }
        const clearView = () => {
          if (signal.aborted) return;
          latest = undefined;
          onAccessRefused?.();
        };
        if (response?.status === 401 || response?.status === 403) clearView();
        const result = await consume<T, E>(
          response,
          request.signal,
          deltas,
          clearView,
          (update, patched) => {
            if (signal.aborted) return;
            if (patched) gaps = 0;
            if (retainLatest) latest = update;
            delay = INITIAL_DELAY;
            notify((listener) => listener.onSnapshot, update);
          },
          onHeartbeat,
        );
        if ("gap" in result) {
          if (++gaps >= MAX_GAPS) deltas = false;
          notify((listener) => listener.onError, result.gap, true);
          continue; // Reopen immediately with fresh authorization and no private baseline.
        }
        error = result;
      } catch (cause) {
        error = transportError(cause);
      } finally {
        signal.removeEventListener("abort", abort);
        request.abort();
      }
      if (signal.aborted) return;
      const revoked =
        error.kind === "authorization" ||
        error.status === 401 ||
        error.status === 403 ||
        isWatchScopeChanged(error);
      // An intermediary may send its own 502/503 page before Flower answers.
      const gatewayFailure =
        error.kind === "invalid-response" &&
        !error.headers?.has("x-flower-protocol-version") &&
        [429, 502, 503, 504].includes(error.status ?? 0);
      const retry = !revoked && (error.retryable || gatewayFailure);
      const hint = error.retryAfterMs ?? 0n;
      if (revoked) latest = undefined;
      notify((listener) => listener.onError, error, retry);
      if (!retry || signal.aborted) return;
      let remaining = hint > BigInt(delay) ? hint : BigInt(delay);
      // setTimeout accepts at most a signed 32-bit delay. Keep a longer server
      // hint exact; cancellation remains immediate between and during timers.
      while (remaining > 0n && !signal.aborted) {
        const step = remaining > 2_147_483_647n ? 2_147_483_647n : remaining;
        await pause(Number(step), signal);
        remaining -= step;
      }
      delay = Math.min(MAX_DELAY, delay * 2);
    }
  }

  identity.addEventListener("abort", retire, { once: true });
  external?.addEventListener("abort", cancel, { once: true });
  if (identity.aborted || external?.aborted) cancel();
  else
    queueMicrotask(() => {
      void run().finally(cancel);
    });
  return {
    get latest() {
      // Another listener on this identity or signal may run first.
      return identity.aborted || external?.aborted ? undefined : latest;
    },
    cancel,
  };
}
