// run.sh compiles this consumer against the installed package and both deployed manifests.
import { createClient, type ReadToken, type WatchSnapshot } from "@flower-local/browser";
import type { Queries as WriteQueries, Mutations as Writes } from "./doc-snippets.js";
import type { Mutations, Queries } from "./sql-queries.js";

const endpoint = new URL("/flower", location.origin).href;
const joins = createClient<Queries, Mutations>({ endpoint, db: "joins", module: "tasks" });
const writes = createClient<WriteQueries, Writes>({ endpoint, db: "writes", module: "tasks" });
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

export async function changeProjectTasks() {
  const project = "p";
  const created = await writes.mutate("put_project", { id: project, project: { name: "work" } });
  if (!created.ok) throw new Error(created.error.message);
  for (const id of ["a", "b"]) {
    const row = await writes.mutate("put_task", {
      id,
      task: { project, title: id, owner: "old", priority: "Normal", due: 0, notes: null },
    });
    if (!row.ok) throw new Error(row.error.message);
  }
  const stale = await writes.mutate(
    "remove_tasks",
    { project },
    { expectedRevision: created.revision },
  );
  const assignment = await writes.mutate("reassign_tasks", { project, new_owner: "new" });
  const deletion = writes.prepareMutation("remove_tasks", { project });
  const removed = await deletion.send();
  const replay = await deletion.send();
  const empty = await writes.mutate("remove_tasks", { project });
  for (const receipt of [assignment, removed, replay, empty]) {
    if (!receipt.ok) throw new Error(receipt.error.message);
    receipt.value satisfies number;
  }
  return { stale, assignment, removed, replay, empty };
}
