import {
  type CallError,
  type CallResult,
  counter,
  decodeFailure,
  identityChanged,
  invalidResponse,
  parseWireObject,
  transportError,
  watchHistory,
} from "./protocol.js";
import { InvalidEventStream, readErrorText } from "./sse.js";
import {
  isWatchScopeChanged,
  startWatch,
  type WatchSubscription,
  waitForHeaders,
} from "./watch.js";

export interface PageVersion {
  readonly revision: bigint;
  readonly history: { readonly group: string; readonly incarnation: string };
}

export interface NumberedPage<T> extends PageVersion {
  readonly rows: readonly T[];
  readonly total: number;
  readonly page: number;
  readonly pageCount: number;
  readonly pageSize: number;
  readonly hasPrevious: boolean;
  readonly hasNext: boolean;
}

export interface CursorPage<T> extends PageVersion {
  readonly rows: readonly T[];
  readonly cursor: string | null;
  /** In export mode this marks successful validation of the whole attempt. */
  readonly done: boolean;
}

export type PageState<T, E> =
  | { status: "live"; value: NumberedPage<T> }
  | { status: "synchronizing" | "closed" }
  | { status: "offline" | "denied" | "error"; error: CallError<E> };

export interface PageNavigation {
  /** The target is absolute and corresponds to the screen that received the gesture. */
  goTo(page: number): void;
  /** Resizing starts at page one. */
  resize(pageSize: number): void;
  cancel(): void;
}

export interface CursorOptions {
  mode: "moving" | "export";
  pageSize: number;
  cursor?: string;
  signal?: AbortSignal;
}

export interface NumberedOptions {
  page: number;
  pageSize: number;
  signal?: AbortSignal;
}

export function pageSize(value: number) {
  if (!Number.isSafeInteger(value) || value < 1 || value > 256)
    throw new RangeError("Page size must be an integer from 1 to 256");
  return value;
}

function positive(value: number) {
  if (!Number.isSafeInteger(value) || value < 1) throw new RangeError("Expected a positive page");
  return value;
}

function numbered<T>(
  raw: unknown,
  size: number,
  target: number,
  version: PageVersion,
): NumberedPage<T> {
  if (!raw || typeof raw !== "object") throw new TypeError("Expected a numbered page");
  const p = raw as Record<string, unknown>;
  for (const key of ["total", "page_count", "page", "page_size"]) {
    if (counter(p, key) > BigInt(Number.MAX_SAFE_INTEGER))
      throw new TypeError("Invalid numbered page counters");
  }
  if (
    typeof p.total !== "number" ||
    !Number.isSafeInteger(p.total) ||
    p.total < 0 ||
    p.page_size !== size ||
    p.page_count !== Math.ceil(p.total / size) ||
    typeof p.page !== "number" ||
    !Number.isSafeInteger(p.page) ||
    p.page < 1 ||
    p.page !== Math.min(target, Math.max(1, p.page_count as number)) ||
    !Object.hasOwn(p, "has_previous") ||
    !Object.hasOwn(p, "has_next") ||
    !Object.hasOwn(p, "rows") ||
    p.has_previous !== p.page > 1 ||
    p.has_next !== p.page < (p.page_count as number) ||
    !Array.isArray(p.rows) ||
    p.rows.length !== Math.min(size, p.total - (p.page - 1) * size)
  ) {
    throw new TypeError("Invalid numbered page metadata");
  }
  return {
    ...version,
    rows: p.rows,
    total: p.total,
    page: p.page,
    pageSize: size,
    pageCount: p.page_count as number,
    hasPrevious: p.has_previous,
    hasNext: p.has_next,
  };
}

const maxCursorBytes = 16 * 1024;
function validCursor(value: unknown): value is string {
  return (
    typeof value === "string" &&
    value.length > 0 &&
    value.length <= maxCursorBytes &&
    (value.length <= maxCursorBytes / 3 || new TextEncoder().encode(value).length <= maxCursorBytes)
  );
}

function cursorPage<T>(
  p: Record<string, unknown>,
  size: number,
  previous: string | undefined,
  version: PageVersion,
): CursorPage<T> {
  if (
    !Object.hasOwn(p, "rows") ||
    !Object.hasOwn(p, "done") ||
    !Object.hasOwn(p, "cursor") ||
    !Array.isArray(p.rows) ||
    p.rows.length > size ||
    typeof p.done !== "boolean" ||
    (p.done
      ? p.cursor !== null
      : !validCursor(p.cursor) || p.cursor === previous || p.rows.length === 0)
  )
    throw new TypeError("Invalid cursor page");
  return { ...version, rows: p.rows, cursor: p.cursor as string | null, done: p.done };
}

export interface PageRead<T> {
  fields: Record<string, unknown>;
  decode(raw: Record<string, unknown>, version: PageVersion): T;
}

export function cursorRead<T>(options: CursorOptions): PageRead<CursorPage<T>> {
  const size = pageSize(options.pageSize);
  const { mode, cursor } = options;
  if (mode !== "moving" && mode !== "export") throw new RangeError("Invalid cursor mode");
  if (cursor !== undefined && !validCursor(cursor)) throw new RangeError("Invalid cursor length");
  return {
    fields: { mode, page_size: size, ...(cursor !== undefined && { cursor }) },
    decode: (raw, version) => cursorPage<T>(raw, size, cursor, version),
  };
}

export function numberedRead<T>(options: NumberedOptions): PageRead<NumberedPage<T>> {
  const size = pageSize(options.pageSize);
  const target = positive(options.page);
  return {
    fields: { mode: "numbered", page: target, page_size: size },
    decode: (raw, version) => numbered<T>(raw, size, target, version),
  };
}

function pageReadError<E>(cause: unknown, response?: Response): CallError<E> {
  if (response?.status === 401 || response?.status === 403) {
    return {
      kind: "authorization",
      code: "access_denied",
      status: response.status,
      message: "Page access denied",
      retryable: false,
      execution: "not_started",
    };
  }
  if (cause instanceof InvalidEventStream) return invalidResponse(cause.message, response);
  return transportError(cause, "unknown", response);
}

export async function receivePage<T, E>(
  send: (extra: Record<string, unknown>, signal: AbortSignal) => Promise<Response>,
  read: PageRead<T>,
  signal: AbortSignal,
  verifyOwner: () => boolean,
): Promise<CallResult<T, E>> {
  const clientSignal = signal;
  const request = new AbortController();
  const cancel = () => request.abort(clientSignal.reason);
  clientSignal.addEventListener("abort", cancel, { once: true });
  // A slow peer cannot keep one page alive indefinitely by trickling a few bytes.
  const deadline = setTimeout(
    () => request.abort(new Error("Page read exceeded 30 seconds")),
    30_000,
  );
  let response: Response | undefined;
  let sent = false;
  async function receive(): Promise<CallResult<T, E>> {
    if (!verifyOwner()) return { ok: false, error: identityChanged("not_started") };
    clientSignal.throwIfAborted();
    signal = request.signal;
    sent = true;
    response = await waitForHeaders(send(read.fields, AbortSignal.any([signal])), request);
    if (signal.aborted) {
      void response.body?.cancel().catch(() => {});
      signal.throwIfAborted();
    }
    const raw = await readErrorText(response.body, signal, 256 * 1024);
    signal.throwIfAborted();
    try {
      const protocol = response.headers.get("x-flower-protocol-version");
      if (protocol !== null && protocol !== "1")
        throw new TypeError("Unsupported page protocol version");
      const p = parseWireObject(raw);
      if (response.status !== 200) {
        if (p.ok !== false) throw new TypeError("Refused page has no failure envelope");
        return { ok: false, error: decodeFailure<E>(p, response) };
      }
      if (p.ok != null && p.ok !== true) throw new TypeError("Refusal presented as a page");
      const history = Object.hasOwn(p, "history") && watchHistory(p.history);
      if (!history) throw new TypeError("Page requires a database history");
      const version = { history, revision: counter(p, "revision") };
      return {
        ok: true,
        value: read.decode(p, version),
        revision: version.revision,
        status: response.status,
        headers: response.headers,
      };
    } catch (cause) {
      return {
        ok: false,
        error: pageReadError(
          new InvalidEventStream(cause instanceof Error ? cause.message : "Invalid page"),
          response,
        ),
      };
    }
  }
  let outcome: CallResult<T, E>;
  try {
    outcome = await receive();
  } catch (cause) {
    outcome = { ok: false, error: pageReadError(cause, response) };
  } finally {
    clearTimeout(deadline);
    clientSignal.removeEventListener("abort", cancel);
  }
  // Response metadata and transport errors can invoke application getters.
  // Fence success and refusal after every such hook has completed.
  const execution = sent ? "unknown" : "not_started";
  if (!verifyOwner()) return { ok: false, error: identityChanged(execution) };
  if (clientSignal.aborted)
    return {
      ok: false,
      error: { ...transportError(clientSignal.reason, execution), retryable: false },
    };
  return outcome;
}

/** Every subscription owns its credentials, connection-local patch baseline and absolute target.
 * Generation checks also fence queued callbacks after a navigation in an observer. */
export function navigate<T, E>(
  open: (target: number, size: number, signal: AbortSignal) => Promise<Response>,
  owner: AbortSignal,
  options: NumberedOptions,
  verifyOwner: () => boolean,
  observe: (state: PageState<T, E>) => void,
): PageNavigation {
  let size = pageSize(options.pageSize);
  let target = positive(options.page);
  const source = options.signal;
  const scope = AbortSignal.any(source ? [owner, source] : [owner]);
  let generation = 0;
  let retry: ReturnType<typeof setTimeout> | undefined;
  let retryDelay = 250;
  let recoveringPatch = false;
  let closed = false;
  let version: PageVersion | undefined;
  let subscription: WatchSubscription<unknown> | undefined;
  function retireSubscription() {
    // Aborting a fetch can synchronously navigate or cancel the entire view.
    const id = ++generation;
    const previous = subscription;
    subscription = undefined;
    previous?.cancel();
    return id;
  }
  function end() {
    if (closed) return false;
    closed = true;
    clearTimeout(retry);
    scope.removeEventListener("abort", aborted);
    retireSubscription();
    return true;
  }
  function aborted() {
    if (!end()) return;
    if (owner.aborted) {
      observe({ status: "denied", error: identityChanged("unknown") });
    } else observe({ status: "closed" });
  }
  function connect(announce: boolean) {
    if (closed) return;
    clearTimeout(retry);
    const id = retireSubscription();
    if (id !== generation) return;
    // Calling a credentials provider may synchronously trigger another navigation.
    const active = () => id === generation && verifyOwner() && id === generation;
    if (announce) observe({ status: "synchronizing" });
    if (id !== generation) return;
    subscription = startWatch<unknown, E>(
      (signal) => open(target, size, signal),
      owner,
      {
        signal: scope,
        onSnapshot(snapshot) {
          if (!active()) return;
          let value: NumberedPage<T>;
          try {
            if (!snapshot.history) throw new TypeError("Page watch requires a database history");
            const sameHistory =
              version?.history.group === snapshot.history.group &&
              version?.history.incarnation === snapshot.history.incarnation;
            if (version && sameHistory && snapshot.revision < version.revision) {
              const retired = retireSubscription();
              if (generation !== retired) return;
              observe({ status: "synchronizing" });
              if (generation === retired) {
                retry = setTimeout(() => connect(false), retryDelay);
                retryDelay = Math.min(10_000, 2 * retryDelay);
              }
              return;
            }
            retryDelay = 250;
            recoveringPatch = false;
            version = { history: snapshot.history, revision: snapshot.revision };
            value = numbered<T>(snapshot.value, size, target, {
              ...version,
              history: { ...version.history },
            });
          } catch (cause) {
            end();
            observe({ status: "error", error: invalidResponse(String(cause)) });
            return;
          }
          const clamped = target !== value.page;
          target = value.page;
          observe({ status: "live", value });
          if (clamped && id === generation) connect(false);
        },
        onError(error, reconnecting) {
          if (!active()) return;
          if (
            error.kind === "invalid-response" &&
            error.code === "unexpected_patch" &&
            !recoveringPatch
          ) {
            // Recover from a lost base once. A peer sending patches before a
            // fresh snapshot would otherwise trigger an unbounded retry loop.
            recoveringPatch = true;
            connect(true);
            return;
          }
          const denied =
            error.kind === "authorization" ||
            error.status === 401 ||
            error.status === 403 ||
            isWatchScopeChanged(error);
          if (!reconnecting || denied) end();
          observe({ status: denied ? "denied" : reconnecting ? "offline" : "error", error });
        },
      },
      () => {
        if (id === generation) observe({ status: "synchronizing" });
      },
      undefined,
      active,
    );
  }
  scope.addEventListener("abort", aborted, { once: true });
  if (scope.aborted) aborted();
  else connect(true);
  return {
    goTo(page) {
      target = positive(page);
      connect(true);
    },
    resize(newSize) {
      size = pageSize(newSize);
      target = 1;
      connect(true);
    },
    cancel() {
      if (end()) observe({ status: "closed" });
    },
  };
}

/** A private attempt owns a staging object until publish atomically makes it visible. */
export interface ExportAttempt<T> {
  append(rows: readonly T[], signal: AbortSignal): Promise<void>;
  publish(signal: AbortSignal): Promise<void>;
  discard(): Promise<void>;
}

export interface ExportOptions<T> {
  pageSize: number;
  /** If opening fails, the SDK aborts this attempt signal so partial resources can be released. */
  begin(signal: AbortSignal): Promise<ExportAttempt<T>>;
  maxAttempts?: number;
  signal?: AbortSignal;
}

async function delay(ms: number, signal: AbortSignal) {
  signal.throwIfAborted();
  await new Promise<void>((resolve, reject) => {
    const abort = () => {
      clearTimeout(timer);
      reject(signal.reason);
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", abort);
      resolve();
    }, ms);
    signal.addEventListener("abort", abort, { once: true });
  });
}

/** Stage at most one page per read; the final successful server response commits the attempt. */
export async function exportPages<T, E>(
  read: (cursor: string | null) => Promise<CallResult<CursorPage<T>, E>>,
  signal: AbortSignal,
  options: ExportOptions<T>,
  verifyOwner: () => boolean,
): Promise<PageVersion> {
  const limit = options.maxAttempts ?? 3;
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > 100)
    throw new RangeError("Invalid export attempt limit");
  const begin = options.begin;
  function verifyIdentity() {
    if (!verifyOwner()) {
      const error = identityChanged("unknown");
      throw new Error(error.message, { cause: error });
    }
  }
  function verify() {
    verifyIdentity();
    signal.throwIfAborted();
  }
  const pause = (ms: number) => delay(ms, signal).finally(verify);
  for (let attempt = 1; ; ++attempt) {
    verify();
    const staging = new AbortController();
    const sinkSignal = AbortSignal.any([signal, staging.signal]);
    let sink: ExportAttempt<T> | undefined;
    let published = false;
    try {
      sink = await begin.call(options, sinkSignal);
      let cursor: string | null = null;
      let opened: PageVersion | undefined;
      let retries = 0;
      for (;;) {
        signal.throwIfAborted();
        const result = await read(cursor);
        if (!result.ok) {
          verify();
          const error = result.error;
          const hint = error.retryAfterMs ?? 0n;
          if (
            error.kind !== "authorization" &&
            error.kind !== "business" &&
            error.retryable &&
            retries++ < 2 &&
            hint <= 2_000n
          ) {
            await pause(Math.max(100 * retries, Number(hint)));
            continue;
          }
          if (
            attempt < limit &&
            error.origin === "host" &&
            ((error.status === 409 && error.code === "cursor_restart") ||
              (error.status === 410 && error.code === "cursor_expired"))
          )
            break;
          throw Object.assign(new Error(result.error.message), { cause: result.error });
        }
        retries = 0;
        const page = result.value;
        if (
          opened &&
          (opened.history.group !== page.history.group ||
            opened.history.incarnation !== page.history.incarnation ||
            opened.revision !== page.revision)
        )
          throw new Error("Export reference revision changed");
        opened ??= { revision: page.revision, history: page.history };
        const append = sink.append;
        verify();
        await append.call(sink, page.rows, sinkSignal);
        if (page.done) {
          const publish = sink.publish;
          verify();
          await publish.call(sink, sinkSignal);
          published = true;
          return { revision: page.revision, history: page.history };
        }
        cursor = page.cursor;
      }
    } finally {
      if (!published) {
        // begin may have acquired resources before failing to return a handle.
        staging.abort();
        try {
          await sink?.discard();
        } finally {
          // A new account must not receive the previous owner's cleanup diagnostics.
          verifyIdentity();
        }
        signal.throwIfAborted();
      }
    }
    await pause(Math.min(2_000, 100 * 2 ** (attempt - 1)));
  }
}
