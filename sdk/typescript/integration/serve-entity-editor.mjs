// Launch with "pnpm run example:entity-editor". The upstream node, credentials and
// editable records belong to this temporary loopback demo only.
import { createInterface } from "node:readline/promises";
import { call, routes, tokens } from "./action-harness.mjs";
import { harness } from "./harness.mjs";

const cleanup = [];
const dispatch = routes();
for (const parcel of ["A", "B"]) {
  await call(dispatch, "mutate", "replace_note", { parcel, note: `Deliver parcel ${parcel}` });
  for (const driver of ["Alice", "Karim"])
    await call(dispatch, "mutate", "parcel_editor", { parcel, driver, allowed: true });
}
const accounts = new Map([
  [`Bearer ${tokens.alice}`, "Alice"],
  [`Bearer ${tokens.karim}`, "Karim"],
]);
const proxy = await harness(
  {
    after(fn) {
      cleanup.push(fn);
    },
  },
  undefined,
  (req, res) => {
    if (req.method === "POST" && req.url === "/editor-account") {
      const account = accounts.get(req.headers.authorization);
      res
        .writeHead(account ? 200 : 403, {
          "content-type": "application/json",
          "cache-control": "no-store",
        })
        .end(JSON.stringify(account ?? null));
      return true;
    }
    if (req.url !== "/edit") return false;
    res
      .writeHead(200, {
        "content-type": "text/html; charset=utf-8",
        "cache-control": "no-store",
        "referrer-policy": "no-referrer",
      })
      .end(`<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Flower parcel editor</title>
<style>body{max-width:38em;margin:4em auto;font:18px system-ui;padding:1em}textarea{display:block;width:100%;margin:.5em 0;min-height:6em;font:inherit}button{padding:.5em 1em;margin:.4em .5em .4em 0}output{display:block;margin-top:1em}</style>
<main></main><script type="module">
import {mountParcelEditor} from "/sdk/entity-editor.js";
const params = new URLSearchParams(location.hash.slice(1));
history.replaceState(null,"",location.pathname);
const credentials = params.get("token");
const parcel = params.get("parcel");
const login = new AbortController();
addEventListener("pagehide",()=>login.abort(),{once:true});
const root = document.querySelector("main");
if(credentials && parcel) {
  const identity = await fetch("/editor-account",{method:"POST",headers:{authorization:"Bearer "+credentials},signal:login.signal});
  if(identity.ok) {
    const session = {account:await identity.json(),organization:"depot",credentials};
    mountParcelEditor(root,{endpoint:new URL(location.origin),parcel,session,signal:login.signal});
  } else root.textContent="Access denied.";
} else root.textContent="Open your session link from the terminal.";
</script></html>`);
    return true;
  },
);
console.log(
  "Open two session links. Edit the same parcel to see a conflict, or different parcels to save independently.",
);
for (const [account, token] of [
  ["Alice", tokens.alice],
  ["Karim", tokens.karim],
]) {
  for (const parcel of ["A", "B"])
    console.log(
      `${account} · ${parcel}    ${proxy.url}/edit#${new URLSearchParams({ parcel, token })}`,
    );
}
const rl = createInterface({ input: process.stdin, output: process.stdout });
try {
  await rl.question("Press Return to stop.\n");
} finally {
  rl.close();
  for (const fn of cleanup) await fn();
}
