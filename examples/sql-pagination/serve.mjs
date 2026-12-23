// Expose only the browser assets and the two read endpoints on a loopback port.
import { createServer } from "node:http";
import { execFileSync } from "node:child_process";
import { tmpdir } from "node:os";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createInterface } from "node:readline";
import { Readable } from "node:stream";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { fixtureParcel, provision, root } from "./node.mjs";

export async function serve(endpoint, port = 0) {
  const dir = await mkdtemp(resolve(tmpdir(), "flower-dispatch-ts-"));
  let script;
  try {
    execFileSync(
      process.execPath,
      [
        resolve(root, "sdk/typescript/node_modules/typescript/bin/tsc"),
        "-p",
        resolve(root, "examples/sql-pagination/tsconfig.json"),
        "--outDir",
        dir,
      ],
      { stdio: "inherit" },
    );
    script = await readFile(resolve(dir, "dispatch.js"));
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
  const server = createServer(async (req, res) => {
    const abort = new AbortController();
    res.on("close", () => abort.abort());
    try {
      const path = req.url.split("?")[0];
      if (
        req.method === "POST" &&
        ["/flower/v1/page", "/flower/v1/watch-page"].includes(path)
      ) {
        const upstream = await fetch(
          new URL(path.slice("/flower".length), endpoint),
          {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: req,
            duplex: "half",
            signal: abort.signal,
          },
        );
        const headers = {
          "content-type": upstream.headers.get("content-type") ?? "application/json",
          "cache-control": "no-store",
        };
        for (const name of ["retry-after", "x-flower-protocol-version"]) {
          const value = upstream.headers.get(name);
          if (value !== null) headers[name] = value;
        }
        res.writeHead(upstream.status, headers);
        res.flushHeaders();
        if (upstream.body)
          Readable.fromWeb(upstream.body)
            .on("error", () => res.destroy())
            .pipe(res);
        else res.end();
        return;
      }
      const file = [
        "/",
        "/dispatch.html",
        "/examples/sql-pagination/dispatch.html",
      ].includes(path)
        ? "examples/sql-pagination/dispatch.html"
        : ["/dispatch.js", "/examples/sql-pagination/dispatch.js"].includes(
              path,
            )
          ? "examples/sql-pagination/dispatch.js"
          : /^\/sdk\/typescript\/dist\/[a-z][a-z-]*\.js$/.test(path)
            ? path.slice(1)
            : null;
      if (req.method !== "GET" || !file) {
        res.writeHead(404).end();
        return;
      }
      const bytes =
        file === "examples/sql-pagination/dispatch.js"
          ? script
          : await readFile(resolve(root, file));
      res.writeHead(200, {
        "content-type": file.endsWith(".html")
          ? "text/html;charset=utf-8"
          : "text/javascript;charset=utf-8",
      });
      res.end(bytes);
    } catch {
      if (!res.headersSent) res.writeHead(502);
      res.end();
    }
  });
  await new Promise((ok, fail) =>
    server.once("error", fail).listen(port, "127.0.0.1", ok),
  );
  return {
    url: "http://127.0.0.1:" + server.address().port,
    close: async () => {
      const closed = new Promise((ok) => server.close(ok));
      server.closeAllConnections();
      await closed;
    },
  };
}

async function dispatchConsole(node, app) {
  console.log("Open " + app.url + " in two tabs and sign in as each courier.");
  for (const driver of ["Alice", "Karim"])
    console.log(driver, node.tokens[driver]);
  console.log("Inventory export environment for this node");
  console.log(
    "export FLOWER_ENDPOINT='" +
      node.endpoint +
      "' FLOWER_CREDENTIALS='" +
      JSON.stringify(node.tokens.Alice) +
      "'",
  );
  const cli = createInterface({ input: process.stdin, output: process.stdout });
  console.log(
    "After jumping to Alice's last page, enter move, insert, reorder, edit, revoke or quit.",
  );
  const endInput = () => cli.close();
  process.once("SIGINT", endInput);
  process.once("SIGTERM", endInput);
  try {
    for await (const line of cli) {
      switch (line.trim()) {
        case "move":
          await node.update([fixtureParcel(201, "Karim")]);
          break;
        case "insert":
          await node.update([fixtureParcel(5000)]);
          break;
        case "reorder": {
          const change = fixtureParcel(5000);
          change.parcel.priority = 0;
          await node.update([change]);
          break;
        }
        case "edit": {
          const change = fixtureParcel(195);
          change.parcel.label = "Fragile";
          await node.update([change]);
          break;
        }
        case "revoke":
          await node.grant(node.tokens.Alice, null);
          break;
        case "quit":
          cli.close();
          break;
        default:
          console.log("Commands: move, insert, reorder, edit, revoke, quit");
      }
    }
  } finally {
    process.off("SIGINT", endInput);
    process.off("SIGTERM", endInput);
    cli.close();
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const node = await provision();
  try {
    const app = await serve(node.endpoint, Number(process.env.PORT ?? 4173));
    try {
      await dispatchConsole(node, app);
    } finally {
      await app.close();
    }
  } finally {
    await node.close();
  }
}
