import type { Json } from "./json.js";
import { superseded } from "./offline-store.js";
import type { CallError, CallResult } from "./protocol.js";
import { invalidResponse, retryableStatus, transportError } from "./protocol.js";
import {
  type WatchOptions,
  type WatchSnapshot,
  type WatchSubscription,
  watchFailure,
} from "./watch.js";

/** Only the server can certify that pages of a changing query belong together. */
export interface VersionedPage {
  version: string;
  cursor: string | null;
}

export interface PagePlan<P, A, T> {
  /** Logical view parameters. Transport page size and cursors do not identify data. */
  cacheArgs: Json;
  /** Check every page and saved view against the same principal. */
  matchesScope?(value: P | T): boolean;
  /** The continuation must have the same version as the first page. */
  collect(first: P, next: (args: A) => Promise<P>): Promise<T>;
  /** Time allowed per continuation, including the response body. */
  pageTimeoutMs: number;
  retryDelayMs: number;
  maxRetryDelayMs: number;
  /** Called while assembling a new view. The last saved view remains intact. */
  onSyncing?(): void;
}

// A peer or a new connection can observe another principal before the current
// stream notices the change. This local refusal also revokes sibling views.
export const pageScopeChanged = Object.freeze({
  kind: "authorization",
  code: "client_page_scope_changed",
  message: "The paged view belongs to a different principal",
  execution: "not_started",
  retryable: false,
} as const);

// Keep reading the live stream during continuation requests. A newer first
// page cancels the old traversal. Only a finished traversal reaches the cache.
export function watchPages<P, A, T, E>(
  subscribe: (observer: WatchOptions<P, E>) => WatchSubscription<P>,
  read: (
    args: A,
    signal: AbortSignal,
    onHeaders: (response: Response) => void,
  ) => Promise<CallResult<P, E>>,
  plan: PagePlan<P, A, T>,
  observer: WatchOptions<T, E>,
): WatchSubscription<T> {
  let stream: WatchSubscription<P> | undefined;
  let latest: WatchSnapshot<T> | undefined;
  let head: WatchSnapshot<P> | undefined;
  let collecting: AbortController | undefined;
  let pageBackoff: CallError<E> | undefined;
  let retry: ReturnType<typeof setTimeout> | undefined;
  let reset = false;
  let closed = false;
  let delay = plan.retryDelayMs;

  function interrupt() {
    const backoff = pageBackoff;
    pageBackoff = undefined;
    collecting?.abort();
    return backoff;
  }

  function cancel() {
    closed = true;
    clearTimeout(retry);
    interrupt();
    stream?.cancel();
    latest = undefined;
    head = undefined;
  }

  function restart(error: CallError<E>) {
    stream?.cancel();
    interrupt();
    const { retry: reconnect } = watchFailure(error);
    observer.onError?.(error, reconnect);
    if (!closed && reconnect) {
      const hint = error.retryAfterMs ?? 0n;
      schedule(hint > BigInt(delay) ? hint : BigInt(delay));
      delay = Math.min(delay * 2, Math.max(plan.maxRetryDelayMs, plan.retryDelayMs));
    }
  }

  // A server's Retry-After can exceed a single browser timer.
  function schedule(remaining: bigint) {
    if (closed) return;
    const step = remaining > 0x7fff_ffffn ? 0x7fff_ffffn : remaining;
    retry = setTimeout(() => {
      if (remaining > step) schedule(remaining - step);
      else open();
    }, Number(step));
  }

  async function assemble(first: WatchSnapshot<P>) {
    const traversal = new AbortController();
    const { signal } = traversal;
    const { history, value } = first;
    const page = value as VersionedPage | null;
    const version = page?.version;
    let failure: CallError<E> | undefined;
    async function next(args: A) {
      signal.throwIfAborted();
      const request = new AbortController();
      const stop = () => request.abort();
      signal.addEventListener("abort", stop, { once: true });
      const timeout = setTimeout(stop, plan.pageTimeoutMs);
      try {
        const aborted = new Promise<never>((_, reject) => {
          request.signal.addEventListener("abort", () => reject(request.signal.reason), {
            once: true,
          });
        });
        // The deadline can win the race while the body is stalled. Retain
        // Retry-After even when the transport never settles after abort.
        let response: Response | undefined;
        const reading = read(args, request.signal, (reply) => {
          response = reply;
          // A new first page or disconnect can abort the read before its
          // body or deadline. Neither can shorten an HTTP retry delay.
          if (!request.signal.aborted && retryableStatus(reply.status)) {
            const advice = transportError(new Error("Page request interrupted"), "unknown", reply);
            if (advice.retryAfterMs) pageBackoff = advice;
          }
        });
        const result = await Promise.race([reading, aborted]).catch((cause) => {
          failure = transportError(
            request.signal.aborted ? new Error("Page request timed out") : cause,
            "unknown",
            response,
          );
          throw failure;
        });
        signal.throwIfAborted();
        if (!result.ok) {
          failure = result.error;
          throw failure;
        }
        // Versions are per principal. A different driver is a scope change
        // even if the new driver's version would otherwise trigger a retry.
        if (plan.matchesScope?.(result.value) === false) {
          failure = pageScopeChanged;
          throw failure;
        }
        const token = result.readToken;
        if (
          !history ||
          token?.group !== history.group ||
          token.incarnation !== history.incarnation ||
          BigInt(token.revision) < first.revision ||
          (result.value as VersionedPage | null)?.version !== version
        ) {
          failure = transportError(new Error("The view changed during pagination"));
          throw failure;
        }
        return result.value;
      } finally {
        clearTimeout(timeout);
        signal.removeEventListener("abort", stop);
      }
    }
    try {
      if (!version || typeof version !== "string") throw new Error("Missing page version");
      // Even a lagging member can report a change of driver. Check the
      // principal before comparing revisions or retaining the old view.
      if (plan.matchesScope?.(value) === false) return restart(pageScopeChanged);
      // Keep a lagging reconnect's reset for the first usable page.
      reset ||= first.reset;
      if (head && superseded(first, head)) return;
      head = first;
      const backoff = interrupt();
      if (backoff) return restart(backoff);
      collecting = traversal;
      // The server fixes the history when it opens the stream. During startup
      // even a single-page route needs a new subscription to learn its incarnation.
      if (!history) return restart(transportError(new Error("Watch history is not ready")));
      if (page.cursor !== null) plan.onSyncing?.();
      const result = await plan.collect(value, next);
      if (signal.aborted) return;
      if (failure) return restart(failure);
      latest = { ...first, value: result, reset };
      delay = plan.retryDelayMs;
      reset = false;
      observer.onSnapshot(latest);
    } catch {
      if (!signal.aborted) restart(failure ?? invalidResponse("Invalid paged view"));
    }
  }

  function open() {
    if (closed) return;
    stream = subscribe({
      onSnapshot(first) {
        if (!closed) void assemble(first);
      },
      onError(error, reconnecting) {
        const backoff = interrupt();
        if (closed) return;
        if (
          reconnecting &&
          backoff?.retryAfterMs &&
          backoff.retryAfterMs > (error.retryAfterMs ?? 0n)
        )
          return restart(backoff);
        observer.onError?.(error, reconnecting);
      },
    });
  }
  open();
  return {
    get latest() {
      return latest;
    },
    cancel,
  };
}
