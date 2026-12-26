import type { OfflineSubscription } from "@ipsomachina/flower-browser";
import { createActionQueue, type ListedAction } from "@ipsomachina/flower-browser/actions";
import type {
  DeliveryMutations,
  DeliveryQueries,
} from "@ipsomachina/flower-browser/examples/mark-delivered";
import type { Mutations, Queries } from "./routes.js";

type Matches<T extends true> = T;
export type ExampleContract = Matches<
  [Pick<Queries, keyof DeliveryQueries>, Pick<Mutations, keyof DeliveryMutations>] extends [
    DeliveryQueries,
    DeliveryMutations,
  ]
    ? [DeliveryQueries, DeliveryMutations] extends [
        Pick<Queries, keyof DeliveryQueries>,
        Pick<Mutations, keyof DeliveryMutations>,
      ]
      ? true
      : false
    : false
>;

export async function recover(endpoint: string, view: OfflineSubscription<string[]>) {
  const queue = createActionQueue<Mutations>({
    endpoint,
    db: "sdk",
    module: "routes",
    contract: "routes-delivery-v2",
    sharedWorker: true,
    session: () => ({ account: "A", organization: "org", credentials: "example" }),
  });
  // @ts-expect-error This query alias does not identify a mutation.
  await queue.enqueue("my_route", {});
  // @ts-expect-error Delivery requires the driver of the original route.
  await queue.enqueue("mark_delivered", { parcel: "42", intent: "proof" });
  const alias = Math.random() > 0.5 ? "assign" : "mark_delivered";
  // @ts-expect-error This shape is invalid when the dispatched alias is assign.
  await queue.enqueue(alias, { parcel: "42", intent: "proof", driver: "Alice" });
  const { id } = await queue.enqueue("mark_delivered", {
    parcel: "42",
    intent: "proof",
    driver: "Alice",
  });
  const confirmed = { actionId: id, source: "proof", state: "confirmed" } as const;
  const rejected = { ...confirmed, state: "rejected" } as const;
  const delivered = { parcel: "42", intent: "proof", driver: "Alice" };
  await queue.reconcile("mark_delivered", id, { ...confirmed, value: delivered });
  await queue.reconcile(Math.random() > 0.5 ? "assign" : "grant", id, {
    ...confirmed,
    value: null,
  });
  // @ts-expect-error A dynamic alias might name mark_delivered, whose result cannot be null.
  await queue.reconcile(alias, id, { ...confirmed, value: null });
  // @ts-expect-error A dynamic alias might name assign, whose result must be null.
  await queue.reconcile(alias, id, { ...confirmed, value: delivered });
  const moved = { code: "PARCEL_REASSIGNED", message: "Parcel reassigned" } as const;
  await queue.reconcile(alias, id, { ...rejected, refusal: moved });
  const other = { code: "ASSIGNMENT_REFUSED", message: "Assignment refused" } as const;
  await queue.reconcile("assign", id, { ...rejected, refusal: other });
  // @ts-expect-error The assignment refusal is not a declared delivery refusal.
  await queue.reconcile(alias, id, { ...rejected, refusal: other });
  const receipt = (await queue.get("mark_delivered", id))?.receipt;
  await queue.forget("mark_delivered", id, { coveredBy: view });
  // @ts-expect-error Snapshot data alone cannot check a saved view in the transaction.
  await queue.forget("mark_delivered", id, { coveredBy: view.latest });
  if (receipt?.state === "confirmed") {
    const parcel: string = receipt.value.parcel;
    // @ts-expect-error Recovered delivery has no amount field.
    receipt.value.amount;
    return parcel;
  }
  if (receipt?.state === "rejected") {
    const refusal = receipt.refusal.declared("PARCEL_REASSIGNED");
    // @ts-expect-error Only manifested refusal codes are valid.
    receipt.refusal.declared("UNDECLARED");
    return refusal?.message;
  }
  const knownAlias = (name: keyof Mutations) => name;
  queue.observeHead("42", (row) => {
    if (!row) return;
    // @ts-expect-error The lane head may come from an older contract.
    knownAlias(row.alias);
    if (row.compatible) knownAlias(row.alias);
  });
  const list = await queue.page();
  for (const row of list.items) {
    // @ts-expect-error An old or unreadable entry has no guaranteed mutation alias.
    knownAlias(row.alias);
    if (!row.compatible) {
      const incompatible: ListedAction<Mutations> = row;
      const absent: undefined = incompatible.receipt;
      return absent;
    }
    knownAlias(row.alias);
    if (row.alias === "mark_delivered" && row.receipt?.state === "confirmed")
      return row.receipt.value.intent;
  }
  await queue.reconcile("mark_delivered", id, {
    actionId: id,
    source: "proof",
    state: "confirmed",
    // @ts-expect-error An unrelated result cannot reconcile a delivery.
    value: 7,
  });
}
