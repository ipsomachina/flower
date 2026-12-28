import type { ActionDecision } from "./action-protocol.js";
import type { ViewOrder } from "./offline-store.js";
import type { WatchSnapshot } from "./watch.js";

export type SnapshotOrder = Pick<WatchSnapshot<unknown>, "history" | "revision" | "reset">;
type Decision = Pick<ActionDecision, "state" | "reason" | "uncertain">;

/** Synchronous decisions with no storage or network access. */
export interface OfflineTransitions {
  newerInHistory(next: ViewOrder, previous: ViewOrder): boolean;
  superseded(snapshot: SnapshotOrder, previous: ViewOrder, resetBaseline?: boolean): boolean;
  settle(
    decision: Decision,
    attempts: number,
    budget: number,
    renewed: boolean,
  ): {
    state: Decision["state"];
    attempts: number;
    certainty: "decided" | "unknown" | "not-executed";
    reason: string;
    waiting: boolean;
    definitive: boolean;
  };
}

export function sameHistory(a: SnapshotOrder["history"], b: SnapshotOrder["history"]) {
  return a?.group === b?.group && a?.incarnation === b?.incarnation;
}

// Numeric ABI from flower-offline. Use i64 for revisions to preserve all
// u64 values, including adjacent revisions above Number.MAX_SAFE_INTEGER.
enum History {
  Unknown = 0,
  First = 1,
  Changed = 2,
  Same = 3,
}
enum Order {
  Keep = 0,
  Refresh = 1,
  Stale = 2,
}
const replies = { confirmed: 1, rejected: 1, retry: 2, auth: 3, verify: 4, blocked: 5 };
enum Settlement {
  Decide = 1,
  Wait = 2,
  Stop = 3,
  Exhausted = 4,
  Renewed = 5,
}

function relation(next: ViewOrder, previous: ViewOrder) {
  if (previous.history === undefined)
    return previous.revision === undefined && next.history ? History.First : History.Unknown;
  if (!sameHistory(next.history, previous.history)) return History.Changed;
  return next.history && next.revision !== undefined && previous.revision !== undefined
    ? History.Same
    : History.Unknown;
}

function transitions(
  order: (
    history: History,
    previous: bigint,
    next: bigint,
    reset: boolean,
    missing: boolean,
    wider: boolean,
  ) => Order,
  settle: (reply: number, attempts: number, budget: number, renewed: boolean) => Settlement,
): OfflineTransitions {
  return {
    newerInHistory(next, previous) {
      const wider =
        next.coverage !== undefined &&
        previous.coverage !== undefined &&
        next.coverage > previous.coverage;
      return (
        order(
          relation(next, previous),
          previous.revision ?? 0n,
          next.revision ?? 0n,
          false,
          previous.missing === true,
          wider,
        ) === Order.Refresh
      );
    },
    superseded(next, previous, resetBaseline = false) {
      return (
        order(
          relation(next, previous),
          previous.revision ?? 0n,
          next.revision,
          next.reset || resetBaseline,
          false,
          false,
        ) === Order.Stale
      );
    },
    settle(decision, attempts, budget, renewed) {
      const step = settle(replies[decision.state], attempts, budget, renewed);
      const definitive = step === Settlement.Decide;
      const retry = step === Settlement.Renewed;
      const exhausted = step === Settlement.Exhausted;
      return {
        state: retry ? "retry" : exhausted ? "blocked" : decision.state,
        attempts: retry ? 0 : attempts,
        certainty: definitive ? "decided" : decision.uncertain ? "unknown" : "not-executed",
        reason: retry
          ? "credentials_renewed"
          : exhausted
            ? "attempt_budget_exhausted"
            : decision.reason,
        waiting: retry || step === Settlement.Wait,
        definitive,
      };
    },
  };
}

/** Also used while a model is loading and by version 1 models without these exports. */
export const defaultTransitions = transitions(
  (history, previous, next, reset, missing, wider) => {
    if (history === History.First) return Order.Refresh;
    if (history === History.Changed && !reset) return Order.Stale;
    if (history !== History.Same) return Order.Keep;
    if (next < previous) return Order.Stale;
    return next > previous || missing || wider ? Order.Refresh : Order.Keep;
  },
  (reply, attempts, budget, renewed) => {
    if (reply === replies.confirmed) return Settlement.Decide;
    if (renewed && (reply === replies.auth || reply === replies.verify)) return Settlement.Renewed;
    if (reply === replies.retry && attempts >= budget) return Settlement.Exhausted;
    return reply === replies.retry || reply === replies.auth ? Settlement.Wait : Settlement.Stop;
  },
);
export const { newerInHistory, superseded } = defaultTransitions;

export function offlineTransitions(exports: WebAssembly.Exports): OfflineTransitions {
  const { flower_view_order_v1: order, flower_settle_v1: settle } = exports;
  if (typeof order !== "function" || typeof settle !== "function") return defaultTransitions;
  return transitions(
    (...args) => order(...args),
    (...args) => settle(...args),
  );
}
