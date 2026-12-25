import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";
import { runInNewContext } from "node:vm";

test("the demo's service worker installs a new build past the HTTP cache", async () => {
  const template = await readFile(
    new URL("../../../examples/tasks-compose/sw.template.js", import.meta.url),
    "utf8",
  );
  const listeners = {};
  const added = [];
  class Request {
    constructor(url, options) {
      Object.assign(this, { url, ...options });
    }
  }
  runInNewContext(
    template
      .replace("__DIGEST__", JSON.stringify("build"))
      .replace("__ASSETS__", JSON.stringify(["/routes.html", "/routes.js"])),
    {
      Request,
      caches: { open: async () => ({ addAll: async (requests) => added.push(...requests) }) },
      self: {
        addEventListener: (type, listener) => {
          listeners[type] = listener;
        },
        skipWaiting() {},
      },
    },
  );
  let installed;
  listeners.install({
    waitUntil: (work) => {
      installed = work;
    },
  });
  await installed;
  assert.deepEqual(
    added.map(({ url, cache }) => [url, cache]),
    [
      ["/routes.html", "reload"],
      ["/routes.js", "reload"],
    ],
  );
});
