import { type CallError, transportError } from "./protocol.js";
import { defaultMaxWatchEventBytes } from "./sse.js";
import type { WatchSnapshot } from "./watch.js";

/** true loads the bundled module alongside the SDK. Override the URL for a bundled application. */
export type SharedWorkerOption = boolean | URL;
export type WatchRequest = {
  type: "watch";
  scope: string;
  url: string;
  payload: string;
  maxWatchEventBytes: number;
};
export type ClientMessage =
  | WatchRequest
  | { type: "model"; url: string; maxBytes: number }
  | { type: "evaluate"; id: number; operation: "evaluate" | "route"; input: unknown }
  | { type: "dispatch"; group: string; wake: boolean; prefer: boolean }
  | { type: "release" | "ping" | "close" | "ack" | "clearRoute" };

export type CoordinatorMessage =
  | { type: "ready"; models?: boolean; jsonInput?: boolean; watchEventLimit?: boolean }
  | { type: "loaded" | "unavailable" }
  | { type: "result"; id: number; value: unknown }
  | { type: "failed"; id: number; range: boolean; message: string }
  | { type: "pong" | "wake" }
  | { type: "denied"; status: 401 | 403 }
  | { type: "turn"; granted: boolean }
  | { type: "snapshot"; snapshot: WatchSnapshot<unknown> }
  | { type: "error"; error: Omit<CallError<unknown>, "headers">; headers?: [string, string][] };

interface Connection {
  send(message: ClientMessage): void;
  close(): void;
}

export function connect(
  option: SharedWorkerOption,
  receive: (message: CoordinatorMessage) => void,
  lost: () => void,
): Connection | undefined {
  if (!option || typeof SharedWorker === "undefined") return;
  let worker: SharedWorker;
  try {
    const url = option === true ? new URL("./shared-worker.js", import.meta.url) : option;
    worker = new SharedWorker(url, { type: "module" });
  } catch {
    return;
  }
  const port = worker.port;
  let closed = false;
  function close() {
    if (closed) return;
    closed = true;
    worker.onerror = null;
    port.onmessage = port.onmessageerror = null;
    port.removeEventListener("close", fail);
    port.postMessage({ type: "close" });
    port.close();
  }
  function fail() {
    if (closed) return;
    close();
    lost();
  }
  worker.onerror = (error) => {
    error.preventDefault();
    fail();
  };
  port.addEventListener("close", fail);
  port.onmessageerror = fail;
  port.onmessage = ({ data }: MessageEvent<CoordinatorMessage>) => receive(data);
  return {
    close,
    send(message) {
      if (closed) return;
      try {
        port.postMessage(message);
      } catch {
        fail();
      }
    },
  };
}

export interface RemoteWatch<T, E> {
  consume(
    deliver: (snapshot: WatchSnapshot<T>) => void,
    denied?: (status: 401 | 403) => void,
  ): Promise<CallError<E>>;
}

// Hooks and Headers cannot be cloned through a MessagePort.
function restoreError<E>(message: Extract<CoordinatorMessage, { type: "error" }>): CallError<E> {
  const error = {
    ...message.error,
    ...(message.headers && { headers: new Headers(message.headers) }),
  } as CallError<E>;
  if (error.kind === "business") {
    const { code, message } = error;
    const failure = { code, message, ...("details" in error && { details: error.details }) };
    error.declared = (...codes) =>
      codes.some((value) => value === code) ? (failure as E) : undefined;
  }
  return error;
}

// A stale shell may lack the module. Fall back if loading or the handshake fails.
export function sharedWatch<T, E>(
  option: SharedWorkerOption,
  request: WatchRequest,
  signal: AbortSignal,
  local: () => Promise<Response>,
  onInterrupted?: () => void,
): Promise<Response | RemoteWatch<T, E>> {
  return new Promise((resolve, reject) => {
    let finish: ((error: CallError<E>) => void) | undefined;
    let snapshot: ((value: WatchSnapshot<T>) => void) | undefined;
    let refused: ((status: 401 | 403) => void) | undefined;
    let denial: CallError<never> | undefined;
    let heartbeat: ReturnType<typeof setInterval> | undefined;
    let pingSent: number | undefined;
    const timeout = setTimeout(fallback, 2000);
    const connection = connect(option, receive, fallback);
    function close() {
      signal.removeEventListener("abort", cancel);
      clearTimeout(timeout);
      clearInterval(heartbeat);
      connection?.close();
    }
    function cancel() {
      close();
      if (finish) finish(transportError(signal.reason));
      else reject(signal.reason);
    }
    function fallback() {
      close();
      if (signal.aborted) return cancel();
      if (finish) {
        if (denial) return finish(denial);
        onInterrupted?.();
        return finish(transportError(new Error("Shared watch interrupted")));
      }
      resolve(local());
    }
    function receive(message: CoordinatorMessage) {
      pingSent = undefined;
      switch (message.type) {
        case "ready":
          // A worker started by an older tab always uses the default limit.
          if (!message.watchEventLimit && request.maxWatchEventBytes !== defaultMaxWatchEventBytes)
            return fallback();
          clearTimeout(timeout);
          resolve({
            consume(deliver, denied) {
              return new Promise((done) => {
                finish = done;
                snapshot = deliver;
                refused = denied;
                if (signal.aborted) return cancel();
                heartbeat = setInterval(() => {
                  // A background tab can miss several ticks. Only time an
                  // unanswered ping, starting when the tab actually sent it.
                  const now = Date.now();
                  if (pingSent !== undefined) {
                    if (now - pingSent >= 30_000) fallback();
                    return;
                  }
                  pingSent = now;
                  connection?.send({ type: "ping" });
                }, 10_000);
                connection?.send(request);
              });
            },
          });
          break;
        case "snapshot":
          if (!signal.aborted) snapshot?.(message.snapshot as WatchSnapshot<T>);
          connection?.send({ type: "ack" });
          break;
        case "denied":
          // The worker is still reading the detailed error. Losing its port
          // during that read must not turn a refusal into a reconnect.
          denial = {
            kind: "authorization",
            code: "access_denied",
            message: "Watch access refused",
            status: message.status,
            execution: "not_started",
            retryable: false,
          };
          if (!signal.aborted) refused?.(message.status);
          break;
        case "error":
          close();
          finish?.(restoreError<E>(message));
          break;
      }
    }
    signal.addEventListener("abort", cancel, { once: true });
    if (signal.aborted) cancel();
    else if (!connection) fallback();
  });
}

// The coordinator selects a tab per scope and contract. The tab reads fresh
// credentials before each send. IndexedDB claims survive a worker loss.
export function dispatchCoordinator(option: SharedWorkerOption, group: string, wake: () => void) {
  let pending: ((granted: boolean) => void) | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let connection = connect(
    option,
    (message) => {
      if (message.type === "wake") wake();
      if (message.type === "turn") complete(message.granted);
    },
    close,
  );
  function complete(granted: boolean) {
    clearTimeout(timer);
    pending?.(granted);
    pending = undefined;
  }
  function close() {
    connection?.close();
    connection = undefined;
    complete(true);
  }
  return {
    turn(notify: boolean, prefer: boolean) {
      if (!connection) return true;
      return new Promise<boolean>((resolve) => {
        pending = resolve;
        timer = setTimeout(close, 2000);
        connection?.send({ type: "dispatch", group, wake: notify, prefer });
      });
    },
    release() {
      connection?.send({ type: "release" });
    },
    close,
  };
}
