import { createActionQueue } from "@flower-local/browser/actions";
import type {
  DeliveryMutations,
  DeliveryQueries,
} from "@flower-local/browser/examples/mark-delivered";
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

export async function recover(endpoint: string) {
  const queue = createActionQueue<Mutations>({
    endpoint,
    db: "sdk",
    module: "routes",
    contract: "v1",
    session: () => ({ account: "A", organization: "org", credentials: "example" }),
  });
  // @ts-expect-error This query alias does not identify a mutation.
  await queue.enqueue("my_route", {});
  // @ts-expect-error Delivery requires both the parcel and a business intent.
  await queue.enqueue("mark_delivered", { parcel: "42" });
  const alias = Math.random() > 0.5 ? "assign" : "mark_delivered";
  // @ts-expect-error This shape is invalid when the dispatched alias is assign.
  await queue.enqueue(alias, { parcel: "42", intent: "proof" });
  const { id } = await queue.enqueue("mark_delivered", { parcel: "42", intent: "proof" });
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
  const list = await queue.page();
  for (const row of list.items) {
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
