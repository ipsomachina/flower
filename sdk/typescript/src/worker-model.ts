import { type CoordinatorMessage, connect, type SharedWorkerOption } from "./coordinator.js";
import { type Json, serialize } from "./json.js";
import {
  defaultOfflineModelBytes,
  loadModelInstance,
  type ModelInstance,
} from "./offline-model.js";
import type { OfflineTransitions } from "./offline-transitions.js";
import {
  type Gesture,
  type Journal,
  type ModelQuery,
  type Projection,
  projectRoute,
  type Route,
} from "./route-projection.js";

export interface WorkerModelOptions {
  /** Ends the per-login instance and all evaluations, including during loading. */
  signal: AbortSignal;
  /** Start the bundled worker by default. Use false for local execution. */
  sharedWorker?: SharedWorkerOption;
  maxBytes?: number;
}

const disconnected = Symbol("disconnected");
type Operation = "evaluate" | "route";

// No application data crosses the port until a fresh instance has loaded.
// The worker shares compiled code and owns the memory for this port alone.
function openInstance(
  url: string,
  option: SharedWorkerOption,
  maxBytes: number,
  signal: AbortSignal,
) {
  const calls = new Map<
    number,
    {
      resolve(value: unknown): void;
      reject(error: unknown): void;
      timer: ReturnType<typeof setTimeout>;
    }
  >();
  let next = 0;
  let closed = false;
  let started!: (ok: boolean) => void;
  const ready = new Promise<boolean>((resolve) => {
    started = resolve;
  });
  let timer = setTimeout(close, 2000);
  let heartbeat: ReturnType<typeof setInterval> | undefined;
  const connection = connect(option, receive, close);
  function close() {
    if (closed) return;
    closed = true;
    signal.removeEventListener("abort", close);
    clearTimeout(timer);
    clearInterval(heartbeat);
    connection?.close();
    started(false);
    for (const call of calls.values()) {
      clearTimeout(call.timer);
      if (signal.aborted) call.reject(signal.reason);
      else call.resolve(disconnected);
    }
    calls.clear();
  }
  function receive(message: CoordinatorMessage) {
    if (message.type === "ready") {
      if (!message.models || !message.jsonInput) return close();
      clearTimeout(timer);
      timer = setTimeout(close, 30000);
      connection?.send({ type: "model", url, maxBytes });
    } else if (message.type === "loaded") {
      clearTimeout(timer);
      heartbeat = setInterval(() => connection?.send({ type: "ping" }), 20000);
      started(true);
    } else if (message.type === "unavailable") close();
    else if (message.type === "result" || message.type === "failed") {
      const call = calls.get(message.id);
      if (!call) return;
      clearTimeout(call.timer);
      calls.delete(message.id);
      if (message.type === "result") call.resolve(message.value);
      else
        call.reject(message.range ? new RangeError(message.message) : new Error(message.message));
    }
  }
  signal.addEventListener("abort", close, { once: true });
  if (!connection || signal.aborted) close();
  return {
    ready,
    clearRoute() {
      connection?.send({ type: "clearRoute" });
    },
    get active() {
      return !closed;
    },
    run(operation: Operation, input: unknown) {
      signal.throwIfAborted();
      if (closed) return disconnected;
      const id = ++next;
      return new Promise<unknown>((resolve, reject) => {
        calls.set(id, { resolve, reject, timer: setTimeout(close, 10000) });
        connection?.send({ type: "evaluate", operation, input, id });
      });
    },
  };
}

async function runtime<S, A, Q, R>(source: URL | WebAssembly.Module, options: WorkerModelOptions) {
  const { signal, sharedWorker = true, maxBytes = defaultOfflineModelBytes } = options;
  signal.throwIfAborted();
  if (!Number.isInteger(maxBytes) || maxBytes < 1 || maxBytes > 0x7fff_ffff)
    throw new RangeError("Offline model maxBytes must be an integer from 1 to 2147483647");
  const artifact = source instanceof URL ? new URL(source.href) : source;
  const remote =
    sharedWorker && artifact instanceof URL
      ? openInstance(artifact.href, sharedWorker, maxBytes, signal)
      : undefined;
  let local: ModelInstance<S, A, Q, R> | undefined;
  let loading: Promise<ModelInstance<S, A, Q, R>> | undefined;
  function fallback() {
    signal.throwIfAborted();
    loading ??= loadModelInstance<S, A, Q, R>(artifact, { signal, maxBytes }).then(
      (model) => {
        local = model;
        return model;
      },
      (error) => {
        // A worker can disappear while offline. Share this failed attempt
        // with its callers, then let a later evaluation try again.
        loading = undefined;
        throw error;
      },
    );
    return loading;
  }
  if (!(await remote?.ready)) await fallback();
  signal.throwIfAborted();
  return {
    signal,
    get worker() {
      return remote?.active === true;
    },
    clearRoute() {
      remote?.clearRoute();
    },
    get transitions() {
      return local?.transitions;
    },
    run(
      operation: Operation,
      input: unknown,
      runLocal: (model: ModelInstance<S, A, Q, R>) => R,
    ): R | Promise<R> {
      signal.throwIfAborted();
      if (local) return runLocal(local);
      const pending = remote?.run(operation, input) ?? disconnected;
      return Promise.resolve(pending).then(async (value) => {
        signal.throwIfAborted();
        if (value !== disconnected) return value as R;
        return runLocal(await fallback());
      });
    },
  };
}

export interface WorkerModel<S, A, Q, R> {
  /** False when using the local fallback. */
  readonly worker: boolean;
  evaluate(input: { snapshot: S; actions: readonly A[]; query: Q }): Promise<R>;
}

/** Evaluate pure JSON queries asynchronously, keeping Wasm off the UI thread. */
export async function loadWorkerModel<S = Json, A = Json, Q = Json, R = Json>(
  source: URL | WebAssembly.Module,
  options: WorkerModelOptions & { decode?: (value: unknown) => R },
): Promise<WorkerModel<S, A, Q, R>> {
  // A login change can reuse the options object while a result is in flight.
  const { decode } = options;
  const model = await runtime<S, A, Q, R>(source, options);
  return {
    get worker() {
      return model.worker;
    },
    async evaluate(input) {
      model.signal.throwIfAborted();
      // Capture the same wire data for both paths. A retry may run long after
      // the caller edits the inputs, and structured cloning loses JSON hooks.
      const { snapshot, actions, query } = input;
      const wire = serialize({ snapshot, actions, query });
      const result = await model.run("evaluate", wire, (local) => local.evaluateJson(wire));
      model.signal.throwIfAborted();
      return decode ? decode(result) : result;
    },
  };
}

export async function loadRouteRuntime(
  source: URL | WebAssembly.Module,
  options: WorkerModelOptions,
) {
  const model = await runtime<Route, Gesture, ModelQuery, Projection>(source, options);
  let previous: Route | undefined;
  return {
    get transitions(): OfflineTransitions | undefined {
      return model.transitions;
    },
    clear() {
      if (previous) model.clearRoute();
      previous = undefined;
    },
    project(snapshot: Route, prefix: string, journal: Journal) {
      // A watch publishes immutable snapshots. Keep the route in the
      // worker across keystrokes and send only the new journal and prefix.
      const input = { ...(previous !== snapshot && { snapshot }), prefix, journal };
      previous = snapshot;
      return model.run("route", input, (local) => projectRoute(local, snapshot, prefix, journal));
    },
  };
}
