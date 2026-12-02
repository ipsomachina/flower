import assert from "node:assert/strict";
import test from "node:test";

import { normalizeEndpoint } from "../dist/endpoint.js";
import {
  isLegacyNumericView,
  isLegacyOriginScope,
  scopeKey,
  viewKey,
} from "../dist/offline-key.js";

const endpoint = normalizeEndpoint("https://flower.test");
const scope = { account: "alice", organization: "garden" };

test("the deployment base, db, module and local scope isolate views", () => {
  const key = (base, db = "db", module = "tasks", identity = scope) =>
    scopeKey(normalizeEndpoint(base), db, module, identity);
  const north = key("https://flower.test/north");
  assert.equal(key("https://FLOWER.test:443/north/./"), north);
  assert.equal(key("https://flower.test/north/?#"), north);
  assert.equal(key("https://flower.test/équipe-a"), key("https://flower.test/%C3%A9quipe-a/"));
  assert.equal(
    north,
    JSON.stringify(["https://flower.test/north", "db", "tasks", "alice", "garden"]),
    "an existing entry with a known mount keeps its address",
  );

  const keys = [
    key(endpoint),
    north,
    key("https://flower.test//"),
    key("https://flower.test/north//"),
    key("https://flower.test/south"),
    key("https://flower.test/north/inner"),
    key("http://flower.test"),
    key("https://flower.test:444"),
    key("https://other.test"),
    key(endpoint, "db2"),
    key(endpoint, "db", "tasks2"),
    key(endpoint, "db", "tasks", { ...scope, account: "karim" }),
    key(endpoint, "db", "tasks", { ...scope, organization: "moon" }),
    key(endpoint, "db", "tasks", { account: "alice" }),
    key(endpoint, "db", "tasks", { account: "alice", organization: "null" }),
  ];
  assert.equal(new Set(keys).size, keys.length);
  const legacy = JSON.stringify([endpoint.origin, "db", "tasks", "alice", "garden"]);
  assert.ok(isLegacyOriginScope(legacy));
  assert.ok(keys.every((address) => address !== legacy && !isLegacyOriginScope(address)));
  assert.notEqual(
    key(endpoint, "db", "tasks", { account: "a|b", organization: "c" }),
    key(endpoint, "db", "tasks", { account: "a", organization: "b|c" }),
  );
});

test("view keys normalize wire objects while preserving arrays, types and data properties", () => {
  const key = (wire) => viewKey("contract-1", "tasks.route", `{"args":${wire}}`);
  assert.equal(
    key('{"q":[{"z":0,"__proto__":null,"10":1,"2":3,"01":"a"}],"a":true}'),
    key('{ "a": true, "q": [{"01":"a","2":3,"10":1,"__proto__":null,"z":0}] }'),
  );
  for (const [left, right] of [
    ['["a","b"]', '["b","a"]'],
    ["{}", '{"x":null}'],
    ["{}", '{"__proto__":null}'],
    ['{"toJSON":2}', '{"toJSON":"2"}'],
    ["[]", "null"],
    ['{"keys":[-0]}', '{"keys":[0]}'],
    ['["null"]', "[null]"],
  ]) {
    assert.notEqual(key(left), key(right));
  }
  assert.notEqual(key("[]"), viewKey("contract-2", "tasks.route", '{"args":[]}'));
  assert.notEqual(key("[]"), viewKey("contract-1", "tasks.other", '{"args":[]}'));
});

test("only legacy numeric arguments need a new address", () => {
  for (const [wire, numeric] of [
    ["9007199254740992", true],
    ['{"n":[null,0]}', true],
    ['{"123":"45","items":[null]}', false],
    ['"zero"', false],
  ]) {
    const old = `["1","route",${wire}]`;
    const current = viewKey("1", "route", `{"args":${wire}}`);
    assert.equal(isLegacyNumericView(old), numeric);
    assert.equal(current === old, !numeric);
    assert.equal(isLegacyNumericView(current), false);
  }
  assert.equal(isLegacyNumericView('["view",17,null]'), false);
});

test("missing local identities and versions fail before persistence", () => {
  for (const invalid of [{}, { account: "" }, { account: "alice", organization: "" }]) {
    assert.throws(() => scopeKey(endpoint, "db", "tasks", invalid), TypeError);
  }
  assert.throws(() => viewKey("", "tasks.route", '{"args":null}'), TypeError);
  for (const invalid of [
    "file:///tasks",
    "https://user:password@flower.test/a",
    "https://flower.test/a?token=x",
    "https://flower.test/a#fragment",
  ]) {
    assert.throws(() => normalizeEndpoint(invalid), TypeError);
  }
});
