import assert from "node:assert/strict";
import test from "node:test";
import { setImmediate as settled } from "node:timers/promises";
import { watchProjection } from "../dist/projections.js";

const declaration = { version: 1, capabilities: ["causal_read_ack", "projection_v1"] };

test("discovery gates credentials and the first request must leave room for a full cursor", async () => {
  for (const [discovery, expected] of [
    [new Response("invalid"), "projection_unsupported"],
    [Response.json({ ...declaration, capabilities: [] }), "projection_unsupported"],
    [
      Response.json({ ...declaration, capabilities: ["causal_read_ack"] }),
      "projection_unsupported",
    ],
    [
      Response.json(declaration, { headers: { "x-flower-protocol-version": "2" } }),
      "projection_unsupported",
    ],
    [Response.json(declaration), "projection_request_too_large"],
  ]) {
    let reads = 0;
    const calls = [];
    const controller = new AbortController();
    const [error, retry] = await new Promise((resolve) => {
      watchProjection({
        endpoint: "https://example.test",
        db: "demo",
        module: "routes",
        scope: { account: "Alice" },
        storage: "memory",
        signal: controller.signal,
        name: "route",
        args: { driver: "Alice" },
        version: 1,
        visibility: "driver",
        credentials() {
          reads++;
          return "é".repeat(13000);
        },
        async fetch(url) {
          calls.push(url.pathname);
          return discovery;
        },
        onState() {},
        onError(error, retry) {
          resolve([error, retry]);
        },
      });
    });
    controller.abort();
    assert.equal(error.code, expected);
    assert.equal(retry, false);
    assert.deepEqual(calls, ["/v1/protocol"]);
    assert.equal(reads, expected === "projection_unsupported" ? 0 : 1);
  }
});

test("projection retries honor server advice and reset backoff only on a complete cut", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const session = new AbortController();
  t.after(() => session.abort());
  const cursors = [];
  const page = {
    version: 1,
    kind: "bootstrap",
    base: null,
    history: { group: "east", incarnation: "7" },
    revision: "1",
    cursor: "saved",
    changes: [],
    examined: 1,
  };
  function stream(event, data, delay) {
    const headers = { "content-type": "text/event-stream" };
    if (delay) headers["Retry-After"] = delay;
    return new Response(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`, { headers });
  }
  watchProjection({
    endpoint: "https://example.test",
    db: "demo",
    module: "routes",
    scope: { account: "Alice" },
    storage: "memory",
    signal: session.signal,
    name: "route",
    args: { driver: "Alice" },
    version: 1,
    visibility: "driver",
    async fetch(url, request) {
      if (url.pathname === "/v1/protocol") return Response.json(declaration);
      cursors.push(JSON.parse(request.body).cursor);
      switch (cursors.length) {
        case 1:
          return stream("error", { version: 1, status: 503 }, "2");
        case 2:
          return stream("projection", { version: 1, kind: "reset", reason: "retry" }, "3");
        case 3:
          return stream("projection", { ...page, complete: false });
        case 4:
          return stream("projection", { ...page, complete: true });
        default:
          return new Response("Forbidden", { status: 403 });
      }
    },
    onState() {},
  });
  await settled();
  for (const [i, delay] of [2000, 3000, 1000, 250].entries()) {
    t.mock.timers.tick(delay - 1);
    await settled();
    assert.equal(cursors.length, i + 1);
    t.mock.timers.tick(1);
    await settled();
    assert.equal(cursors.length, i + 2);
  }
  assert.deepEqual(cursors, [null, null, null, null, "saved"]);
});

test("compact bootstrap charges expanded bytes and accepts ordinary repairs", async () => {
  const shared = { driver: "Zoé", nested: { n: 1 } };
  const keys = ["a", "é"];
  const bytes = Buffer.byteLength(JSON.stringify(keys.map((k) => [k, shared])));
  async function load(pages, maxBytes = bytes) {
    const controller = new AbortController();
    try {
      return await new Promise((resolve) => {
        watchProjection({
          endpoint: "https://example.test",
          db: "demo",
          module: "routes",
          scope: { account: "Alice" },
          storage: "memory",
          signal: controller.signal,
          name: "route",
          args: { driver: "Zoé" },
          version: 1,
          visibility: "driver",
          maxBytes,
          async fetch(url, request) {
            if (url.pathname === "/v1/protocol") return Response.json(declaration);
            assert.equal(Object.hasOwn(JSON.parse(request.body), "compact"), false);
            const data = pages.map((page, i) => {
              const event = {
                version: 1,
                kind: "bootstrap",
                history: { group: "east", incarnation: "7" },
                revision: "1",
                base: i ? String(i) : null,
                cursor: String(i + 1),
                examined: 2,
                complete: i === pages.length - 1,
                ...page,
              };
              return `event: projection\ndata: ${JSON.stringify(event)}\n\n`;
            });
            return new Response(data.join(""), {
              headers: { "content-type": "text/event-stream" },
            });
          },
          onState(state) {
            if (state.kind === "confirmed") resolve(state.snapshot.value);
          },
          onError() {
            resolve(null);
          },
        });
      });
    } finally {
      controller.abort();
    }
  }
  const compact = { keys, shared };
  const view = await load([compact]);
  assert.deepEqual(view.get("é"), shared);
  assert.ok(Object.isFrozen(view.get("a").nested));
  assert.equal(await load([compact], bytes - 1), null);
  const repaired = await load([
    compact,
    {
      changes: [
        ["a", null],
        ["é", {}],
      ],
    },
  ]);
  assert.deepEqual(repaired.rows, [["é", {}]]);
  for (const bad of [
    { keys },
    { shared },
    { keys: ["a", "a"], shared },
    { keys, shared: null },
    { ...compact, changes: [] },
  ])
    assert.equal(await load([bad]), null);
});
