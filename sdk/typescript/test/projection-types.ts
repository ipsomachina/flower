import type { Json } from "@ipsomachina/flower-browser";
import { createProjections } from "@ipsomachina/flower-browser/projections";

interface Projections {
  route: { version: 1; args: { driver: string }; row: { label: string; note?: string | null } };
  team: { version: 2; args: { team: string }; row: { items: { id: string }[]; data: Json } };
}

const routes = createProjections<Projections>({
  endpoint: "https://example.test",
  db: "demo",
  module: "routes",
  budget: { scopeRows: 200_000, totalRows: 500_000 },
});
const options = {
  scope: { account: "alice" },
  visibility: "driver",
  signal: new AbortController().signal,
  version: 1 as const,
};
const route = routes.watch(
  "route",
  { driver: "Alice" },
  {
    ...options,
    scrubReplacements: true,
    onProgress(progress) {
      const phase: "bootstrap" | "delta" = progress.phase;
      void phase;
      // @ts-expect-error a partial page cannot expose private rows
      void progress.rows;
    },
    onState(view) {
      if (view.kind === "empty") return;
      view.snapshot.value.read({
        search: { field: "label", text: "oak" },
        where: { note: null },
        orderBy: "label",
      });
      // @ts-expect-error a membership field is not necessarily selected
      view.snapshot.value.read({ orderBy: "driver" });
      const row = view.snapshot.value.get("a");
      // @ts-expect-error field masks can omit note
      const note: string | null = row?.note;
      void note;
    },
  },
);
const removal: Promise<void> = route.purge();
void removal;
route.cancel();
const invalid = { ...options, onState() {} };
// @ts-expect-error argument names must match the declared slice
routes.watch("route", { team: "A" }, invalid);
// @ts-expect-error a public query need not be a declared projection
routes.watch("detail", { driver: "A" }, invalid);
// @ts-expect-error version 1 cannot open a version 2 projection
routes.watch("team", { team: "A" }, invalid);
declare const name: "team" | "route";
// @ts-expect-error narrow a dynamic alias before supplying arguments and version
routes.watch(name, { team: "A" }, invalid);
routes.watch(
  "team",
  { team: "A" },
  {
    ...options,
    version: 2,
    onState(view) {
      if (view.kind === "empty") return;
      const row = view.snapshot.value.get("team");
      if (row) {
        if (typeof row.data === "string") row.data.toUpperCase();
        // @ts-expect-error values inside projected arrays are frozen
        if (row.items[0]) row.items[0].id = "changed";
      }
    },
  },
);
