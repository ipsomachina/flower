// run.sh compiles this consumer against the installed package and the deployed JOIN example.
import { createClient, type ReadToken, type WatchSnapshot } from "@ipsomachina/flower-browser";
import type { Mutations, Queries } from "./sql-queries.js";

const endpoint = new URL("/flower", location.origin).href;
const joins = createClient<Queries, Mutations>({ endpoint, db: "joins", module: "tasks" });
const filter = { owner: "owner", limit: 10 };
type LeftRow = { task_title: string; project_name?: string | null };

export const snapshots: WatchSnapshot<LeftRow[]>[] = [];
export function watchTasks() {
  return joins.watch("all_project_tasks", filter, {
    onSnapshot: (snapshot) => snapshots.push(snapshot),
  });
}

export async function innerTasks(atLeast?: ReadToken) {
  const result = await joins.query("project_tasks", filter, atLeast ? { atLeast } : {});
  if (result.ok) result.value satisfies { task_title: string; project_name?: string }[];
  return result;
}
