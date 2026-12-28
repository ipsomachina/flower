import type { RemoteWatch } from "./coordinator.js";
import type { Json } from "./json.js";
import {
  type CallError,
  counter,
  decimalCounter,
  decodeCall,
  decodeFailure,
  invalidResponse,
  parseWireObject,
  retryableStatus,
  transportError,
  unsupportedProtocol,
} from "./protocol.js";
import { defaultMaxWatchEventBytes, InvalidEventStream, readErrorText, readEvents } from "./sse.js";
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
  /** Apply per-connection patches privately and deliver complete results. */
  deltas?: boolean;
  onSnapshot: (snapshot: WatchSnapshot<T>) => void;
  onError?: (error: CallError<E>, reconnecting: boolean) => void;
  signal?: AbortSignal;
}

export interface WatchObserver<T, E> extends WatchOptions<T, E> {
  behindView?: (snapshot: WatchSnapshot<T>) => boolean;
}

export interface WatchSubscription<T> {
  readonly latest: WatchSnapshot<T> | undefined;
  cancel(): void;
}

// A peer can advance a saved revision after the stream delivered its last frame.
export interface LiveWatch<T> extends WatchSubscription<T> {
  catchUp?(): void;
}

// The host emits this 503 when reauthorization changes an existing stream's principal.
// Application errors and authorization hooks are free to choose their own error codes.
export function isWatchScopeChanged<E>(error: CallError<E>): boolean {
  return error.origin === "host" && error.status === 503 && error.code === "watch_scope_changed";
}

// Apply the same reconnect policy to the stream and its page requests. An
// intermediary may return its own error page before Flower can answer.
export function watchFailure<E>(error: CallError<E>) {
  const revoked =
    error.kind === "authorization" ||
    error.status === 401 ||
    error.status === 403 ||
    isWatchScopeChanged(error);
  const gatewayFailure =
    error.kind === "invalid-response" &&
    !error.headers?.has("x-flower-protocol-version") &&
    retryableStatus(error.status ?? 0);
  return { revoked, retry: !revoked && (error.retryable || gatewayFailure) };
}

function snapshot<T>(text: string, reset: boolean, deltas: boolean): WatchSnapshot<T> {
  const body = parseWireObject(text, "snapshot");
  if (deltas && (body.id === undefined || body.history === undefined))
    throw new TypeError("A delta watch needs a frame ID and history");
  if (!Object.hasOwn(body, "value")) throw new TypeError("Watch snapshot has no value");
  let history: WatchSnapshot<T>["history"];
  if (body.history === null) history = null;
  else if (body.history !== undefined) {
    const h = body.history;
    if (
      typeof h !== "object" ||
      !("group" in h) ||
      typeof h.group !== "string" ||
      !h.group ||
      !("incarnation" in h)
    ) {
      throw new TypeError("Watch history requires a group and an incarnation");
    }
    const incarnation = decimalCounter(h.incarnation);
    if (incarnation === "0") throw new TypeError("Watch history has zero incarnation");
    history = { group: h.group, incarnation };
  }
  return {
    value: body.value as T,
    revision: counter(body, "revision"),
    ...(body.id === undefined ? {} : { id: counter(body, "id") }),
    ...(history === undefined ? {} : { history }),
    reset,
  };
}

/** Current servers include the originating status in the problem extension.
 * Legacy streams carry only the code and message. Do not invent application
 * error certainty when the legacy code does not establish its origin. */
function eventError<E>(text: string, headers: Headers): CallError<E> {
  const body = parseWireObject(text);
  if ("ok" in body && body.ok !== false) throw new TypeError("Invalid watch error discriminator");
  let status = 500;
  const problem = body.problem;
  if (
    problem &&
    typeof problem === "object" &&
    "status" in problem &&
    typeof problem.status === "number"
  ) {
    status = problem.status;
  } else if (["unauthorized", "forbidden", "ACCESS_DENIED"].includes(String(body.code))) {
    status = 403;
  } else if (
    [
      "shutdown",
      "forward",
      "overloaded",
      "watch_scope_changed",
      "quorum",
      "partition_moving",
    ].includes(String(body.code))
  ) {
    status = 503;
  }
  return decodeFailure<E>(body, { status, headers });
}

async function consume<T, E>(
  response: Response,
  signal: AbortSignal,
  maxWatchEventBytes: number,
  deltas: boolean,
  clearView: () => void,
  deliver: (update: WatchSnapshot<T>, patched: boolean) => void,
): Promise<CallError<E> | { gap: CallError<E> }> {
  try {
    if (typeof response?.status !== "number" || typeof response.headers?.get !== "function") {
      return invalidResponse("Watch fetch did not return an HTTP response");
    }
    const incompatible = unsupportedProtocol(response);
    if (incompatible) {
      void response.body?.cancel().catch(() => {});
      return incompatible;
    }
    if (response.status !== 200) {
      const text = await readErrorText(response.body, signal, maxWatchEventBytes);
      const result = decodeCall<never, E>(text, response, false);
      if (!result.ok) return result.error;
      return invalidResponse("Watch refused with a success envelope", response);
    }
    const contentType = response.headers
      .get("content-type")
      ?.split(";", 1)[0]
      ?.trim()
      .toLowerCase();
    if (contentType !== "text/event-stream" || !response.body) {
      void response.body?.cancel().catch(() => {});
      return invalidResponse("Watch requires a text/event-stream body", response);
    }
    let first = true;
    let baseline: WatchSnapshot<T> | undefined;
    let byteBound = 0;
    let group: string | undefined;
    let incarnation: string | undefined;
    for await (const frame of readEvents(response.body, signal, maxWatchEventBytes)) {
      let update: WatchSnapshot<T>;
      try {
        switch (frame.type) {
          case "error":
            return eventError<E>(frame.data, response.headers);
          case "patch":
            if (!deltas)
              return invalidResponse("Unexpected patch on a snapshot-only watch", response);
            update = applyWatchPatch(frame.data, baseline);
            byteBound += patchSizeBound(frame.data);
            if (byteBound > maxWatchEventBytes) {
              byteBound = materializedBytes(update.value as Json);
              if (byteBound > maxWatchEventBytes)
                throw new TypeError("Patched watch result exceeds maxWatchEventBytes");
            }
            break;
          case "reset":
          case "snapshot":
            update = snapshot<T>(frame.data, first || frame.type === "reset", deltas);
            if (deltas) byteBound = Math.min(maxWatchEventBytes, patchSizeBound(frame.data));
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
        if (frame.type === "error") clearView();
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

/** End the attempt at its deadline even when an injected fetch settles late.
 * A late successful response still owns a body that must be closed. */
function waitForHeaders<T, E>(
  pending: Promise<Response | RemoteWatch<T, E>>,
  request: AbortController,
) {
  const { signal } = request;
  return new Promise<Response | RemoteWatch<T, E>>((resolve, reject) => {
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
          if (reply && "body" in reply) void reply.body?.cancel().catch(() => {});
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

export function startWatch<T, E>(
  open: (
    signal: AbortSignal,
    fresh: boolean,
    deltas: boolean,
  ) => Promise<Response | RemoteWatch<T, E>>,
  identity: AbortSignal,
  options: WatchObserver<T, E>,
  onAccessRefused?: (status: 401 | 403) => void,
  {
    pageBackoff = false,
    retryDelayMs = 250,
    maxRetryDelayMs = 10_000,
    maxWatchEventBytes = defaultMaxWatchEventBytes,
  }: {
    pageBackoff?: boolean;
    retryDelayMs?: number;
    maxRetryDelayMs?: number;
    maxWatchEventBytes?: number;
  } = {},
): LiveWatch<T> {
  let latest: WatchSnapshot<T> | undefined;
  let catchUp: (() => void) | undefined;
  let observer: WatchObserver<T, E> | undefined = options;
  let connect: typeof open | undefined = open;
  const external = options.signal;
  const controller = new AbortController();
  const { signal } = controller;

  function cancel() {
    latest = undefined;
    catchUp = undefined;
    observer = undefined;
    connect = undefined;
    onAccessRefused = undefined;
    identity.removeEventListener("abort", retire);
    external?.removeEventListener("abort", cancel);
    controller.abort();
  }

  // Surface observer exceptions to the application, outside transport retry.
  function notify(callback: (listener: WatchOptions<T, E>) => void) {
    if (!observer) return;
    try {
      callback(observer);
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
      connect !== undefined &&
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
      notify((listener) => listener.onError?.(error, false));
    }
    cancel();
  }

  async function run() {
    const ceiling = Math.max(retryDelayMs, maxRetryDelayMs);
    let delay = retryDelayMs;
    let fresh = false;
    let deltas = options.deltas === true;
    let gaps = 0;
    while (!signal.aborted && connect) {
      let error: CallError<E>;
      // Fetch can hang before a response body exists. Flower's native client
      // bounds this part of each attempt separately from the stream heartbeat.
      const request = new AbortController();
      let timer: ReturnType<typeof setTimeout> | undefined;
      let reset = false;
      let reopen = false;
      const abort = () => request.abort(signal.reason);
      signal.addEventListener("abort", abort, { once: true });
      try {
        const response = await waitForHeaders(connect(request.signal, fresh, deltas), request);
        if (request.signal.aborted) {
          if (response && "body" in response) void response.body?.cancel().catch(() => {});
          throw request.signal.reason;
        }
        const denied = (status: 401 | 403) => {
          clearTimeout(timer);
          catchUp = undefined;
          latest = undefined;
          onAccessRefused?.(status);
        };
        // A lagging member may catch up without changing this query.
        // If no usable frame arrives, bypass any stale shared stream.
        const waitForCatchUp = () => {
          fresh = true;
          timer ??= setTimeout(() => {
            reopen = true;
            request.abort();
          }, delay);
        };
        const deliver = (update: WatchSnapshot<T>) => {
          if (request.signal.aborted) return;
          if (observer?.behindView?.(update)) {
            reset ||= update.reset;
            return waitForCatchUp();
          }
          clearTimeout(timer);
          timer = undefined;
          catchUp = waitForCatchUp;
          fresh = false;
          if (reset) {
            update = { ...update, reset: true };
            reset = false;
          }
          latest = update;
          delay = retryDelayMs;
          notify((listener) => listener.onSnapshot(update));
        };
        if (response && "consume" in response) {
          error = await response.consume(deliver, denied);
        } else {
          if (response?.status === 401 || response?.status === 403) denied(response.status);
          const result = await consume<T, E>(
            response,
            request.signal,
            maxWatchEventBytes,
            deltas,
            () => denied(403),
            (update, patched) => {
              if (patched) gaps = 0;
              deliver(update);
            },
          );
          if ("gap" in result) {
            if (++gaps >= 3) deltas = false;
            if (!pageBackoff) {
              notify((listener) => listener.onError?.(result.gap, true));
              continue;
            }
            error = result.gap;
          } else error = result;
        }
      } catch (cause) {
        error = transportError(cause);
      } finally {
        clearTimeout(timer);
        catchUp = undefined;
        signal.removeEventListener("abort", abort);
        request.abort();
      }
      if (signal.aborted) return;
      if (reopen) {
        delay = Math.min(ceiling, delay * 2);
        continue;
      }
      const { revoked, retry } = watchFailure(error);
      const hint = error.retryAfterMs ?? 0n;
      if (revoked) latest = undefined;
      // A terminal callback may rotate credentials synchronously.
      if (!retry) connect = undefined;
      notify((listener) => listener.onError?.(error, retry));
      if (!retry || signal.aborted) return;
      let remaining = hint > BigInt(delay) ? hint : BigInt(delay);
      // setTimeout accepts at most a signed 32-bit delay. Keep a longer server
      // hint exact; cancellation remains immediate between and during timers.
      while (remaining > 0n && !signal.aborted) {
        const step = remaining > 2_147_483_647n ? 2_147_483_647n : remaining;
        await pause(Number(step), signal);
        remaining -= step;
      }
      delay = Math.min(ceiling, delay * 2);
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
    ...(options.behindView && { catchUp: () => catchUp?.() }),
    get latest() {
      // Another listener on this identity or signal may run first.
      return identity.aborted || external?.aborted ? undefined : latest;
    },
    cancel,
  };
}
