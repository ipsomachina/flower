import { type Json, serialize } from "./json.js";
import { fetchModel } from "./offline-artifact.js";
import { type OfflineTransitions, offlineTransitions } from "./offline-transitions.js";

/** Only application data crosses this boundary. Pass confirmed rows from one
 * scope and history, plus the outstanding actions for those rows in order. */
export interface OfflineModel<Snapshot, Action, Query, Result> {
  /** Shared revision and dispatch decisions. Older models use the SDK fallback. */
  readonly transitions?: OfflineTransitions;
  evaluate(input: { snapshot: Snapshot; actions: readonly Action[]; query: Query }): Result;
}

export interface ModelInstance<S, A, Q, R> extends OfflineModel<S, A, Q, R> {
  evaluateJson(input: string): R;
}

interface ModelOptions<Result> {
  signal?: AbortSignal;
  decode?: (result: unknown) => Result;
  /** Independent limit on each encoded input and output. Defaults to 1 MiB. */
  maxBytes?: number;
}

/** Default limit for each JSON request and response, measured in UTF-8 bytes. */
export const defaultOfflineModelBytes = 1 << 20;
const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });

// Cache code only. A deployment replacing an artifact at the same URL can
// take effect without sharing any instance or cancelling another login.
const compiled = new Map<string, { bytes: Uint8Array; module: Promise<WebAssembly.Module> }>();

export async function compileModel(key: string, data: ArrayBuffer): Promise<WebAssembly.Module> {
  const bytes = new Uint8Array(data);
  if (bytes.length > 2 << 20) return WebAssembly.compile(bytes);
  const cached = compiled.get(key);
  if (
    cached &&
    cached.bytes.length === bytes.length &&
    bytes.every((b, i) => cached.bytes[i] === b)
  )
    return cached.module;
  const module = WebAssembly.compile(bytes);
  if (compiled.size >= 4 && !cached) {
    const oldest = compiled.keys().next();
    if (!oldest.done) compiled.delete(oldest.value);
  }
  compiled.set(key, { bytes, module });
  try {
    return await module;
  } catch (error) {
    if (compiled.get(key)?.module === module) compiled.delete(key);
    throw error;
  }
}

// Neither compilation nor instantiation accepts an AbortSignal. Stop waiting
// for this login immediately, leaving shared compilation available to peers.
async function instantiate(source: URL | WebAssembly.Module, signal?: AbortSignal) {
  async function load() {
    let module: WebAssembly.Module;
    if (source instanceof URL) {
      const key = source.href;
      const bytes = await fetchModel(source, signal);
      signal?.throwIfAborted();
      module = await compileModel(key, bytes);
    } else module = source;
    signal?.throwIfAborted();
    if (WebAssembly.Module.imports(module).length)
      throw new TypeError("An offline model must have no host imports");
    return WebAssembly.instantiate(module);
  }
  if (!signal) return load();
  let abort!: () => void;
  const cancelled = new Promise<never>((_, reject) => {
    abort = () => reject(signal.reason);
    signal.addEventListener("abort", abort, { once: true });
  });
  try {
    return await Promise.race([load(), cancelled]);
  } finally {
    signal.removeEventListener("abort", abort);
  }
}

/**
 * Load an application-owned model built with flower-offline. Use a fresh
 * instance for each login. Like JavaScript, the model must be trusted code.
 * The application can cache the artifact alongside its JS for cold starts.
 */
export async function loadOfflineModel<Snapshot = Json, Action = Json, Query = Json, Result = Json>(
  source: URL | WebAssembly.Module,
  options: ModelOptions<Result> = {},
): Promise<OfflineModel<Snapshot, Action, Query, Result>> {
  return loadModelInstance<Snapshot, Action, Query, Result>(source, options);
}

export async function loadModelInstance<S, A, Q, R>(
  source: URL | WebAssembly.Module,
  options: ModelOptions<R>,
): Promise<ModelInstance<S, A, Q, R>> {
  const { signal, decode, maxBytes = defaultOfflineModelBytes } = options;
  signal?.throwIfAborted();
  if (!Number.isInteger(maxBytes) || maxBytes < 1 || maxBytes > 0x7fff_ffff)
    throw new RangeError("Offline model maxBytes must be an integer from 1 to 2147483647");
  const limit = maxBytes === defaultOfflineModelBytes ? "1 MiB" : `${maxBytes} bytes`;
  const { exports } = await instantiate(source, signal);
  const { memory, flower_input, flower_output, flower_evaluate, flower_version, flower_configure } =
    exports;
  signal?.throwIfAborted();
  if (
    !(memory instanceof WebAssembly.Memory) ||
    typeof flower_input !== "function" ||
    typeof flower_evaluate !== "function" ||
    typeof flower_output !== "function" ||
    typeof flower_version !== "function" ||
    typeof flower_configure !== "function" ||
    flower_version() !== 1
  ) {
    throw new TypeError("Unsupported offline model ABI");
  }
  if (flower_configure(maxBytes) !== 1)
    throw new RangeError("Offline model refused the byte limit");

  const evaluateJson = (input: string): R => {
    signal?.throwIfAborted();
    const bytes = encoder.encode(input);
    if (bytes.length > maxBytes) throw new RangeError(`Offline model input exceeds ${limit}`);
    const start = flower_input(bytes.length);
    if (start !== (start | 0) || start === 0) throw new Error("Offline model refused input");
    // wasm32 pointers arrive as signed i32 values, including offsets above 2 GiB.
    new Uint8Array(memory.buffer, start >>> 0, bytes.length).set(bytes);
    const length = flower_evaluate();
    if (!Number.isInteger(length) || length <= 0)
      throw new Error("Offline model could not evaluate this view");
    if (length > maxBytes) throw new RangeError(`Offline model output exceeds ${limit}`);
    // Either call may grow memory and detach the preceding buffer.
    const offset = flower_output();
    if (offset !== (offset | 0) || offset === 0) throw new Error("Missing offline model output");
    const value = JSON.parse(decoder.decode(new Uint8Array(memory.buffer, offset >>> 0, length)));
    return decode ? decode(value) : value;
  };
  return {
    transitions: offlineTransitions(exports),
    evaluateJson,
    evaluate({ snapshot, actions, query }) {
      signal?.throwIfAborted();
      return evaluateJson(serialize({ snapshot, actions, query }));
    },
  };
}
