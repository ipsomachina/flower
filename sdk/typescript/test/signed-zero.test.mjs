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

for (const rawNumbers of [true, false]) {
  test(`requests encode the exact integer held by a Number (raw numbers: ${rawNumbers})`, async (t) => {
    if (!rawNumbers && JSON.rawJSON) t.mock.property(JSON, "rawJSON", undefined);
    const bodies = [];
    const key = Number(1000000000000000128n);
    const huge = 2 ** 100;
    const client = createClient({
      endpoint: "https://flower.test",
      db: "db",
      module: "keys",
      credentials: () => ({ key }),
      fetch: async (_url, { body }) => {
        bodies.push(body);
        return Response.json({ ok: true, value: null, revision: 1, position: 4 });
      },
    });

    const args = { key, tuple: [-huge, -0, 0] };
    await client.query("read", args);
    await client.prepareMutation("write", args).send();
    for (const body of bodies) {
      assert.ok(
        body.includes(
          '"args":{"key":1000000000000000128,"tuple":[-1267650600228229401496703205376,-0,0]}',
        ),
        body,
      );
      assert.ok(body.includes('"credentials":{"key":1000000000000000128}'), body);
    }
    if (JSON.rawJSON) {
      await client.query("read", { key: JSON.rawJSON("1000000000000000100") });
      assert.ok(bodies.at(-1).includes('"args":{"key":1000000000000000100}'));
    }
  });
}
