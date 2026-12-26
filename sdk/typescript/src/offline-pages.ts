import type { Json } from "./json.js";
import { superseded } from "./offline-store.js";
import type { CallError, CallResult } from "./protocol.js";
import { invalidResponse, retryableStatus, transportError } from "./protocol.js";
import {
  type LiveWatch,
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
  subscribe: (observer: WatchOptions<P, E>, fresh: boolean) => WatchSubscription<P>,
  read: (
    args: A,
    signal: AbortSignal,
    onHeaders: (response: Response) => void,
  ) => Promise<CallResult<P, E>>,
  plan: PagePlan<P, A, T>,
  observer: WatchOptions<T, E>,
  behindView?: (snapshot: WatchSnapshot<P>) => boolean,
): LiveWatch<T> {
  let stream: WatchSubscription<P> | undefined;
  let latest: WatchSnapshot<T> | undefined;
  let head: WatchSnapshot<P> | undefined;
  let collecting: AbortController | undefined;
  let pageBackoff: CallError<E> | undefined;
  let retry: ReturnType<typeof setTimeout> | undefined;
  let reset = false;
  let delivered = false;
  let closed = false;
  let delay = plan.retryDelayMs;

  function interrupt() {
    delivered = false;
    clearTimeout(retry);
    retry = undefined;
    const backoff = pageBackoff;
    pageBackoff = undefined;
    collecting?.abort();
    return backoff;
  }

  function cancel() {
    closed = true;
    interrupt();
    stream?.cancel();
    latest = undefined;
    head = undefined;
  }

  function restart(error: CallError<E>, fresh = false) {
    stream?.cancel();
    stream = undefined;
    interrupt();
    const { retry: reconnect } = watchFailure(error);
    const hint = error.retryAfterMs ?? 0n;
    observer.onError?.(error, reconnect);
    if (!closed && reconnect) retryHead(hint, fresh);
  }

  function retryHead(hint: bigint, fresh: boolean) {
    schedule(hint > BigInt(delay) ? hint : BigInt(delay), fresh);
    delay = Math.min(delay * 2, Math.max(plan.maxRetryDelayMs, plan.retryDelayMs));
  }

  // A server's Retry-After can exceed a single browser timer.
  function schedule(remaining: bigint, fresh: boolean) {
    if (closed) return;
    const step = remaining > 0x7fff_ffffn ? 0x7fff_ffffn : remaining;
    retry = setTimeout(() => {
      retry = undefined;
      if (remaining > step) schedule(remaining - step, fresh);
      else open(fresh);
    }, Number(step));
  }

  async function assemble(first: WatchSnapshot<P>) {
    const traversal = new AbortController();
    const { signal } = traversal;
    const { history, value } = first;
    const page = value as VersionedPage | null;
    const version = page?.version;
    let failure: CallError<E> | undefined;
    let fresh = false;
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
        const nextVersion = (result.value as VersionedPage | null)?.version;
        if (!nextVersion || typeof nextVersion !== "string") {
          failure = invalidResponse("Missing page version");
          throw failure;
        }
        const token = result.readToken;
        if (
          !history ||
          token?.group !== history.group ||
          token.incarnation !== history.incarnation ||
          BigInt(token.revision) < first.revision ||
          nextVersion !== version
        ) {
          // A peer can keep an old first page alive in the worker after
          // continuation requests start seeing a new version or history.
          fresh = true;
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
      const behindHead = head !== undefined && superseded(first, head);
      if (behindHead && !first.reset) return;
      if (!behindHead && history) head = first;
      // The saved revision survives eviction and can predate our very
      // first subscription. A peer can also advance it between frames.
      const behind = behindHead || (!!history && behindView?.(first));
      if (behind && retry !== undefined) return;
      const backoff = interrupt();
      if (backoff) return restart(backoff, behind || !history);
      // The server fixes the history when it opens the stream. During startup
      // a worker can keep replaying the same unidentified snapshot to a new tab.
      if (!history) return restart(transportError(new Error("Watch history is not ready")), true);
      // An unchanged result produces no event as a member catches up. Give
      // the stream one backoff interval to deliver a usable head, then reopen
      // directly. An update or disconnect cancels this timer in interrupt().
      if (behind) return retryHead(0n, true);
      collecting = traversal;
      if (page.cursor !== null) plan.onSyncing?.();
      const result = await plan.collect(value, next);
      if (signal.aborted) return;
      if (failure) return restart(failure, fresh);
      if (behindView?.(first)) return retryHead(0n, true);
      latest = { ...first, value: result, reset };
      delivered = true;
      delay = plan.retryDelayMs;
      reset = false;
      observer.onSnapshot(latest);
    } catch {
      if (!signal.aborted) restart(failure ?? invalidResponse("Invalid paged view"), fresh);
    }
  }

  function open(fresh = false) {
    if (closed) return;
    delivered = false;
    stream?.cancel();
    stream = subscribe(
      {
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
      },
      fresh,
    );
  }
  open();
  return {
    catchUp() {
      // Only a completed traversal can need a second check. In-flight
      // continuations and disconnected streams have their own retry policy.
      if (delivered && retry === undefined) retryHead(0n, true);
    },
    get latest() {
      return latest;
    },
    cancel,
  };
}
