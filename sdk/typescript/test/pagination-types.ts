import { createClient, type PageState } from "@flower-local/browser";
import type { Mutations, Queries } from "./routes.js";

const client = createClient<Queries, Mutations>({
  endpoint: "https://flower.test",
  db: "dispatch",
  module: "parcels",
});
type Row = Queries["watch_rows"]["result"][number];
const args = { parcel: "X" };
const observer = (state: PageState<Row, unknown>) => {
  if (state.status === "live") {
    state.value.rows[0]?.label satisfies string | undefined;
    state.value.revision satisfies bigint;
  }
};
export const sub = client.watchPage("watch_rows", args, { page: 3, pageSize: 5 }, observer);
export const sequential = client.cursorPage("watch_rows", args, { mode: "moving", pageSize: 2 });
export const direct = client.numberedPage("watch_rows", args, { page: 1, pageSize: 2 });
// @ts-expect-error A scalar result has no row type.
client.numberedPage("driver_count", { driver: "Alice" }, { page: 1, pageSize: 1 });
// @ts-expect-error The argument must match the declared contract.
client.cursorPage("watch_rows", { driver: "Alice" }, { mode: "export", pageSize: 25 });
