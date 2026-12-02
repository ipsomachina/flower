import assert from "node:assert/strict";
import test from "node:test";
import { createClient } from "../dist/index.js";

for (const legacy of [false, true]) {
  test(`requests preserve signed zero on the wire (legacy JSON: ${legacy})`, async (t) => {
    if (legacy && JSON.rawJSON) t.mock.property(JSON, "rawJSON", undefined);
    const calls = [];
    let identity = -0;
    const client = createClient({
      endpoint: "https://flower.test",
      db: "db",
      module: "keys",
      credentials: () => ({ id: identity }),
      fetch: async (url, { body }) => {
        calls.push([url.pathname, JSON.parse(body)]);
        return Response.json({ ok: true, value: null, revision: 1, position: 4 });
      },
    });

    const args = { keys: [-0, 0, { negative: -0 }], text: '"\\ud800"' };
    await client.query("read", -0);
    await client.query("read", 0);
    await client.mutate("write", args);
    const prepared = client.prepareMutation("write", args);
    await prepared.send();

    assert.deepEqual(
      calls.map(([path, body]) => [path, body.args, body.credentials]),
      [
        ["/v1/query", -0, { id: -0 }],
        ["/v1/query", 0, { id: -0 }],
        ["/v1/mutate", args, { id: -0 }],
        ["/v1/mutate", args, { id: -0 }],
      ],
    );
    identity = 0;
    assert.equal((await prepared.send()).error.code, "client_identity_changed");
    assert.equal(calls.length, 4);
  });
}
