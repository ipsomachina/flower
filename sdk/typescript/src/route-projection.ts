import type { StoredAction } from "./action-store.js";
import type { OfflineModel } from "./offline-model.js";
import type { OfflineTransitions } from "./offline-transitions.js";

export type Route = { driver: string; parcels: string[]; complete: boolean };
export type Gesture = { parcel: string; intent: string; driver: string };
export type Search = { prefix: string };
export type RouteResult = { remaining: string[]; pending: string[]; complete: boolean };
export type Receipt = { parcel: string; at: string; assigned_here?: boolean };
export type Head = { status: StoredAction["status"]; gesture: Gesture };
export type Journal = { revision: string; heads: Head[]; receipts: Receipt[] };
export type ModelQuery = Search & { journal: Journal };
export type Projection = RouteResult & { receipts: Receipt[] };
export type RouteModel = OfflineModel<Route, Gesture, ModelQuery, Projection>;

export interface RouteProjector {
  readonly transitions?: OfflineTransitions | undefined;
  clear(): void;
  project(snapshot: Route, prefix: string, journal: Journal): Projection | Promise<Projection>;
}

// Stops are independent in this model. A smaller Wasm budget should change
// the number of evaluations, never which stops a prefix can find.
export function projectRoute(
  model: RouteModel,
  snapshot: Route,
  prefix: string,
  journal: Journal,
): Projection {
  try {
    const result = model.evaluate({ snapshot, actions: [], query: { prefix, journal } });
    if (!Array.isArray(result.receipts)) throw new Error("Missing projected receipts");
    return result;
  } catch (error) {
    if (!(error instanceof RangeError) || snapshot.parcels.length < 2) throw error;
    const midpoint = Math.floor(snapshot.parcels.length / 2);
    const left = snapshot.parcels.slice(0, midpoint);
    const right = snapshot.parcels.slice(midpoint);
    const first = new Set(left);
    const part = (parcels: string[], inFirst: boolean) =>
      projectRoute(model, { ...snapshot, parcels }, prefix, {
        revision: journal.revision,
        heads: journal.heads.filter(({ gesture }) => first.has(gesture.parcel) === inFirst),
        receipts: journal.receipts.filter(({ parcel }) => first.has(parcel) === inFirst),
      });
    const a = part(left, true);
    const b = part(right, false);
    const pending = new Set(a.pending.concat(b.pending));
    return {
      remaining: a.remaining.concat(b.remaining),
      pending: journal.heads.map(({ gesture }) => gesture.parcel).filter((id) => pending.has(id)),
      receipts: a.receipts.concat(b.receipts),
      complete: a.complete && b.complete,
    };
  }
}
