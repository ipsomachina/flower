import { createClient, type PageState } from "@ipsomachina/flower-browser";
import type { Mutations, Queries as Routes } from "../../../examples/sql-pagination/parcels.js";
import type { Queries as TestQueries } from "./routes.js";

type Queries = Routes & Pick<TestQueries, "driver_count">;

const client = createClient<Queries, Mutations>({
  endpoint: "https://flower.test",
  db: "dispatch",
  module: "parcels",
});
type Row = Queries["route"]["result"][number];
const args = { driver: "Alice", org: "north" };
const observer = (state: PageState<Row, unknown>) => {
  if (state.status === "live") {
    state.value.rows[0]?.label satisfies string | undefined;
    state.value.revision satisfies bigint;
  }
};
export const sub = client.watchPage("route", args, { page: 3, pageSize: 5 }, observer);
export const sequential = client.cursorPage("route", args, { mode: "moving", pageSize: 2 });
export const direct = client.numberedPage("route", args, { page: 1, pageSize: 2 });
// @ts-expect-error A scalar result has no row type.
client.numberedPage("driver_count", { driver: "Alice" }, { page: 1, pageSize: 1 });
// @ts-expect-error The argument must match the declared contract.
client.cursorPage("route", { driver: "Alice" }, { mode: "export", pageSize: 25 });
