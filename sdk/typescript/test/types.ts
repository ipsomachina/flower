import { createClient, type OfflineView } from "@flower-local/browser";
import type { Json, Mutations, Queries } from "./goblin-pizza.js";
import type { Mutations as TaskMutations, Queries as TaskQueries } from "./provider.js";

export async function checkTypes(endpoint: string) {
  const app = createClient<Queries, Mutations>({ endpoint, db: "test", module: "pizza" });
  const found = await app.query("pizza.shop", ["tenant-1", "store-0"]);
  if (found.ok) {
    const tips: number = found.value.tips;
    // @ts-expect-error The Rust result has no title field.
    found.value.title;
    void tips;
  }
  await app.query("pizza.world", {});
  await app.query("pizza.world", { after: null });
  await app.query("pizza.world", { after: "page" });
  // @ts-expect-error With exactOptionalPropertyTypes, omit the cursor to leave it absent.
  await app.query("pizza.world", { after: undefined });
  // @ts-expect-error A shop query takes a (tenant, shop) tuple.
  await app.query("pizza.shop", "store-0");
  // @ts-expect-error Mutation aliases cannot be queried.
  await app.query("pizza.tip", { shop: ["a", "b"], amount: 1 });
  // @ts-expect-error A query cannot be submitted as a mutation.
  await app.mutate("pizza.shop", ["a", "b"]);
  // @ts-expect-error The tip is a number.
  app.prepareMutation("pizza.tip", { shop: ["a", "b"], amount: "1" });

  const watch = app.watch("pizza.shop", ["tenant-1", "store-0"], {
    deltas: true,
    onSnapshot({ value, revision, id, history, reset }) {
      const current: [number, bigint, bigint | undefined, string | undefined, boolean] = [
        value.tips,
        revision,
        id,
        history?.group,
        reset,
      ];
      void current;
    },
  });
  watch.cancel();
  // @ts-expect-error Only public query aliases can be watched.
  app.watch("pizza.tip", { shop: ["a", "b"], amount: 1 }, { onSnapshot() {} });
  // @ts-expect-error The watched query requires its own argument shape.
  app.watch("pizza.shop", "a", { onSnapshot() {} });
  const alias = Math.random() > 0.5 ? "pizza.world" : "pizza.shop";
  // @ts-expect-error The same dynamic alias must also be narrowed before subscribing.
  app.watch(alias, {}, { onSnapshot() {} });
  // @ts-expect-error Offline watches require arguments valid for every possible query alias.
  app.watchOffline(alias, {}, { scope: { account: "a" }, version: "1", onState() {} });
  const provider = createClient<TaskQueries, TaskMutations>({
    endpoint,
    db: "sdk",
    module: "provider",
  });
  provider.watch(
    "get_task",
    { id: "one" },
    {
      // @ts-expect-error This observer cannot handle a missing task.
      onSnapshot: (s: { value: { owner: string } }) => console.log(s.value.owner),
    },
  );
  provider.watchOffline(
    "get_task",
    { id: "one" },
    {
      scope: { account: "account-a" },
      version: "1",
      // @ts-expect-error The cached or confirmed value may be null.
      onState: (state: OfflineView<NonNullable<TaskQueries["get_task"]["result"]>>) => void state,
    },
  );
  // @ts-expect-error A possibly selected shop method cannot receive world arguments.
  await app.query(alias, {});
  const tips = await app.mutate("pizza.tip", { shop: ["a", "b"], amount: 1 });
  if (tips.ok) {
    const ordering: [bigint, bigint] = [tips.revision, tips.position];
    void ordering;
    app.prepareMutation(
      "pizza.tip",
      { shop: ["a", "b"], amount: 1 },
      { expectedRevision: tips.revision },
    );
    // @ts-expect-error Revision preconditions require an exact bigint.
    app.prepareMutation("pizza.tip", { shop: ["a", "b"], amount: 1 }, { expectedRevision: 1 });
    if (tips.readToken) {
      await app.query("pizza.world", {}, { atLeast: tips.readToken });
      // @ts-expect-error Causal read bounds apply only to queries.
      await app.mutate("pizza.tip", { shop: ["a", "b"], amount: 1 }, { atLeast: tips.readToken });
    }
    // @ts-expect-error A revision alone does not identify a database history.
    await app.query("pizza.world", {}, { atLeast: tips.revision });
  }

  const offline = app.watchOffline("pizza.shop", ["tenant-1", "store-0"], {
    deltas: true,
    scope: { account: "account-a", organization: "org-1" },
    version: "shop-v1",
    onState(state) {
      if (state.kind === "empty") {
        // @ts-expect-error An empty state has no snapshot.
        state.snapshot;
        return;
      }
      const result: Queries["pizza.shop"]["result"] = state.snapshot.value;
      const counters: [bigint, bigint | undefined] = [state.snapshot.revision, state.snapshot.id];
      const confirmedAt: number = state.confirmedAt;
      void [result, counters, confirmedAt];
    },
  });
  offline.cancel();
  // @ts-expect-error Offline views require an explicit contract version.
  app.watchOffline("pizza.world", {}, { scope: { account: "a" }, onState() {} });
  // @ts-expect-error The scope needs a stable account identifier.
  await app.invalidateOfflineScope({ organization: "o" });
  app.watchOffline(
    // @ts-expect-error Only query aliases can opt in to offline storage.
    "pizza.tip",
    { shop: ["a", "b"], amount: 1 },
    { scope: { account: "a" }, version: "1", onState() {} },
  );

  const tasks = createClient<TaskQueries, TaskMutations>({ endpoint, db: "test", module: "tasks" });
  const outcome = await tasks.mutate("put_task", {
    id: "a",
    task: { owner: "a", title: "Review", done: true },
  });
  if (!outcome.ok && outcome.error.kind === "business") {
    const failure = outcome.error.declared("TASK_DONE", "PROVIDER_WRITE_FAILED");
    if (failure) {
      const code: "TASK_DONE" | "PROVIDER_WRITE_FAILED" = failure.code;
      void code;
    }
    // @ts-expect-error This code is not declared by the Rust method.
    outcome.error.declared("SOME_OTHER_CODE");
  }
}

type MethodWithArgs<A> = { args: A; result: null; errors: Json };
// cargo flower emits {} for a Rust method with no argument fields, for example
// crypto-ticket's crypto.randomQuery. Record<never, never> is the same TS shape.
type Empty = Record<never, never>;
interface Shapes {
  empty: MethodWithArgs<Empty>;
  left: MethodWithArgs<{ common?: { tag?: string; left?: boolean }; left?: string }>;
  right: MethodWithArgs<{ common?: { tag?: string; right?: number }; right?: number }>;
  nested: MethodWithArgs<{ entries: Array<Empty | null>; any?: Json }>;
  unavailable: MethodWithArgs<never>;
}

export function checkClosedArguments(endpoint: string, anyValue: Json) {
  const options = { endpoint, db: "test", module: "shop" };
  const pizza = createClient<Queries, Mutations>(options);
  const write = Math.random() > 0.5 ? "pizza.tip" : "pizza.order";
  // @ts-expect-error Each Rust operation rejects the other one's required fields.
  pizza.prepareMutation(write, { shop: ["a", "b"], amount: 1, id: "one", quantity: 1 });
  const read = Math.random() > 0.5 ? "pizza.shop" : "pizza.shop.local";
  pizza.query(read, ["a", "b"]);

  const app = createClient<Shapes, Shapes>(options);
  app.query("empty", {});
  // @ts-expect-error An empty JSON object cannot be a number.
  app.query("empty", 1);
  // @ts-expect-error An empty JSON object has no fields.
  app.mutate("empty", { typo: true });
  const choice = Math.random() > 0.5 ? "left" : "right";
  app.prepareMutation(choice, {});
  app.mutate(choice, { common: { tag: "x" } });
  // @ts-expect-error Both candidate schemas must accept a nested object member.
  app.query(choice, { common: { tag: "x", left: true } });
  // @ts-expect-error Only the right method accepts this argument.
  app.prepareMutation(choice, { right: 3 });
  app.mutate("nested", { entries: [{}, null], any: anyValue });
  // @ts-expect-error An empty object nested in an array still cannot be a number.
  app.query("nested", { entries: [42] });
  // @ts-expect-error An empty Rust enum emitted as never is uncallable.
  app.query("unavailable", null);
  app.watch(choice, { common: {} }, { onSnapshot() {} });
  const offline = { scope: { account: "shop" }, version: "1", onState() {} };
  app.watchOffline(choice, { common: { tag: "x" } }, offline);
  // @ts-expect-error The same candidate restrictions apply to persistent views.
  app.watchOffline(choice, { common: { left: true } }, offline);
  // @ts-expect-error Arrays are not empty JSON objects.
  app.watch("empty", [], { onSnapshot() {} });
  // @ts-expect-error The selected watch might reject the left-only nested key.
  app.watch(choice, { common: { left: true } }, { onSnapshot() {} });
}

// A library can re-export an uninstantiated client factory using its own contracts.
export function readOnlyClient<
  C extends { [P in keyof C]: { args: unknown; result: unknown; errors: unknown } },
>(endpoint: string) {
  return createClient<C, Empty>({ endpoint, db: "test", module: "shop" });
}
