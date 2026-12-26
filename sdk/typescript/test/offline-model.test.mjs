import assert from "node:assert/strict";
import test from "node:test";
import { defaultOfflineModelBytes, loadOfflineModel, loadWorkerModel } from "../dist/index.js";
import { deliveryDefaults, deliverySettings } from "../dist/mark-delivered.js";
import { subscribeModel } from "../dist/offline-artifact.js";
import { defaultTransitions } from "../dist/offline-transitions.js";

test("delivery settings are validated before opening a login", () => {
  assert.deepEqual(deliverySettings({}), deliveryDefaults);
  for (const key of Object.keys(deliveryDefaults)) {
    assert.equal(deliverySettings({ [key]: 128 })[key], 128);
    for (const invalid of [-1, 0, 0.1, null, NaN, "1", Infinity]) {
      assert.throws(() => deliverySettings({ [key]: invalid }), RangeError);
    }
  }
  assert.throws(() => deliverySettings({ pageSize: 10001 }), /pageSize/);
  assert.throws(() => deliverySettings({ maxRouteBytes: 1 }), /maxRouteBytes/);
  assert.throws(() => deliverySettings({ maxModelBytes: 0x80000000 }), /maxModelBytes/);
});

const header = [0, 97, 115, 109, 1, 0, 0, 0];

// An echo model lets us test the loader's independent byte checks, even when
// a guest ignores its configured budget or returns a malformed output length.
function echoModel(t) {
  const module = new WebAssembly.Module(new Uint8Array(header));
  const configured = [];
  let length;
  const exports = {
    memory: new WebAssembly.Memory({ initial: 17 }),
    flower_version: () => 1,
    flower_configure: (n) => {
      configured.push(n);
      return 1;
    },
    flower_input: (n) => {
      length = n;
      return 8;
    },
    flower_evaluate: () => length,
    flower_output: () => 8,
  };
  t.mock.method(WebAssembly, "instantiate", async () => ({ exports }));
  return { module, configured, exports };
}

test("the model byte limit is validated before requesting any code", async (t) => {
  const request = t.mock.method(globalThis, "fetch", () => assert.fail("unexpected request"));
  const url = new URL("https://app.example/model.wasm");
  for (const maxBytes of [null, true, "1", NaN, Infinity, -Infinity, -1, 0, 1.5, 0x8000_0000]) {
    await assert.rejects(loadOfflineModel(url, { maxBytes }), /maxBytes must be an integer/);
  }
  assert.equal(request.mock.callCount(), 0);
});

test("the loader configures the default and supports larger inputs and results", async (t) => {
  const { module, configured } = echoModel(t);
  assert.equal(defaultOfflineModelBytes, 1 << 20);
  const standard = await loadOfflineModel(module);
  assert.equal(standard.transitions, defaultTransitions);
  const input = { snapshot: null, actions: [], query: "é".repeat(1 << 19) };
  assert.throws(() => standard.evaluate(input), /input exceeds 1 MiB/);
  const extended = await loadOfflineModel(module, { maxBytes: 0x7fff_ffff });
  assert.deepEqual(extended.evaluate(input), input);
  await loadOfflineModel(module, { maxBytes: 1 });
  assert.deepEqual(configured, [defaultOfflineModelBytes, 0x7fff_ffff, 1]);
});

test("logins share compilation only for identical bytes and keep separate lifetimes", async (t) => {
  const { module, configured } = echoModel(t);
  const compile = t.mock.method(WebAssembly, "compile", async () => module);
  // Node compiles its own HTTP parser the first time fetch is used.
  const compiled = () =>
    compile.mock.calls.filter(({ arguments: [bytes] }) => bytes.length === 1).length;
  const url = new URL("https://app.example/routes.wasm");
  let version = 1;
  t.mock.method(globalThis, "fetch", async () => new Response(Uint8Array.of(version)));
  const login = new AbortController();
  const [first, second] = await Promise.all([
    loadOfflineModel(url, { signal: login.signal, maxBytes: 512 }),
    loadOfflineModel(url, { maxBytes: 256 }),
  ]);
  login.abort();
  const input = { snapshot: null, actions: [], query: null };
  assert.throws(() => first.evaluate(input), { name: "AbortError" });
  assert.deepEqual(second.evaluate(input), input);
  assert.deepEqual(configured.sort(), [256, 512]);
  assert.equal(compiled(), 1);
  version++;
  await loadOfflineModel(url);
  assert.equal(compiled(), 2);
});

test("a failed compilation can be retried at the same model URL", async (t) => {
  const { module } = echoModel(t);
  const url = new URL("https://app.example/retry.wasm");
  t.mock.method(globalThis, "fetch", async () => new Response(Uint8Array.of(1)));
  const compile = t.mock.method(WebAssembly, "compile", async () => module);
  compile.mock.mockImplementationOnce(async () => {
    throw new WebAssembly.CompileError("Compilation interrupted");
  });
  await assert.rejects(loadOfflineModel(url), /Compilation interrupted/);
  await loadOfflineModel(url);
  assert.equal(compile.mock.callCount(), 2);
});

test("aborting a local model load wins over a later instantiation failure", async (t) => {
  const module = new WebAssembly.Module(new Uint8Array(header));
  const delayed = Promise.withResolvers();
  t.mock.method(WebAssembly, "instantiate", () => delayed.promise);
  const login = new AbortController();
  const loading = loadOfflineModel(module, { signal: login.signal });
  login.abort(new Error("signed out"));
  delayed.reject(new Error("instantiation failed"));
  await assert.rejects(loading, (reason) => reason === login.signal.reason);
});

function interruptWorker(t) {
  const { module } = echoModel(t);
  const compile = t.mock.method(WebAssembly, "compile", async () => module);
  const request = t.mock.method(globalThis, "fetch", async () => new Response(Uint8Array.of(1)));
  const login = new AbortController();
  const { port1, port2 } = new MessageChannel();
  globalThis.SharedWorker = class {
    port = port1;
    constructor() {
      port2.onmessage = ({ data }) => {
        if (data.type === "model") port2.postMessage({ type: "loaded" });
        if (data.type === "evaluate") this.onerror(new Event("error"));
      };
      port2.postMessage({ type: "ready", models: true, jsonInput: true });
    }
  };
  t.after(() => {
    login.abort();
    port2.close();
    delete globalThis.SharedWorker;
  });
  return { request, login, module, compile };
}

test("signing out cancels a worker fallback while another login finishes the same compilation", async (t) => {
  const { login, module, compile } = interruptWorker(t);
  const url = new URL("https://app.example/slow-compile.wasm");
  const started = Promise.withResolvers();
  const compiled = Promise.withResolvers();
  compile.mock.mockImplementation(() => {
    started.resolve();
    return compiled.promise;
  });
  const model = await loadWorkerModel(url, { signal: login.signal });
  const input = { snapshot: null, actions: [], query: "parcel" };
  const pending = model.evaluate(input);
  await started.promise;
  const other = loadOfflineModel(url);
  login.abort(new Error("signed out"));
  const result = await Promise.race([
    pending.catch((error) => error),
    new Promise((resolve) => setImmediate(resolve)),
  ]);
  compiled.resolve(module);
  assert.equal(result, login.signal.reason);
  assert.deepEqual((await other).evaluate(input), input);
  assert.equal(compile.mock.callCount(), 1);
});

test("a worker interruption retries the original model input even after the caller edits it", async (t) => {
  const { login } = interruptWorker(t);
  const model = await loadWorkerModel(new URL("https://app.example/input.wasm"), {
    signal: login.signal,
  });
  assert.equal(model.worker, true);
  const input = { snapshot: ["a"], actions: [], query: { prefix: "a" } };
  const result = model.evaluate(input);
  input.snapshot.push("b");
  input.query.prefix = "b";
  assert.deepEqual(await result, { snapshot: ["a"], actions: [], query: { prefix: "a" } });
  assert.equal(model.worker, false);
});

test("reusing model options cannot deliver a pending local result to the next login", async (t) => {
  const { module } = echoModel(t);
  const next = new AbortController();
  const nextDecode = t.mock.fn();
  for (const abort of [true, false]) {
    const login = new AbortController();
    const options = { signal: login.signal, decode: (result) => result.snapshot };
    const model = await loadWorkerModel(module, options);
    const pending = model.evaluate({ snapshot: "first", actions: [], query: null });
    options.signal = next.signal;
    options.decode = nextDecode;
    if (abort) {
      login.abort();
      await assert.rejects(pending, { name: "AbortError" });
    } else {
      assert.equal(await pending, "first");
    }
    assert.equal(nextDecode.mock.callCount(), 0);
  }
});

test("after worker loss a failed local download can recover on the next evaluation", async (t) => {
  const { request, login } = interruptWorker(t);
  const cancel = t.mock.fn();
  request.mock.mockImplementationOnce(
    async () => new Response(new ReadableStream({ cancel }), { status: 503 }),
  );
  const model = await loadWorkerModel(new URL("https://app.example/fallback.wasm"), {
    signal: login.signal,
  });
  assert.equal(model.worker, true);
  const input = { snapshot: null, actions: [], query: "parcel" };
  await assert.rejects(model.evaluate(input), /503/);
  assert.equal(cancel.mock.callCount(), 1);
  assert.equal(model.worker, false);
  assert.deepEqual(await Promise.all([model.evaluate(input), model.evaluate(input)]), [
    input,
    input,
  ]);
  assert.equal(request.mock.callCount(), 2);
});

test("the final subscriber releases the worker download and a later login can retry", async (t) => {
  const url = "https://app.example/routes.wasm";
  const signals = [];
  t.mock.method(globalThis, "fetch", async (_url, { signal }) => {
    signals.push(signal);
    return new Response(Uint8Array.of(signals.length));
  });
  const closed = () => assert.fail("A closed login received model bytes");
  const a = subscribeModel(url, closed);
  const b = subscribeModel(url, () => closed());
  a();
  assert.equal(signals[0].aborted, false);
  b();
  assert.equal(signals[0].aborted, true);
  const next = Promise.withResolvers();
  subscribeModel(url, next.resolve);
  assert.deepEqual(new Uint8Array(await next.promise), Uint8Array.of(2));
  assert.equal(signals.length, 2);
});

test("request and response limits count encoded bytes independently", async (t) => {
  const { module, exports } = echoModel(t);
  const input = { snapshot: null, actions: [], query: "é" };
  const maxBytes = Buffer.byteLength(JSON.stringify(input));
  const model = await loadOfflineModel(module, { maxBytes });
  assert.deepEqual(model.evaluate(input), input);
  assert.throws(() => model.evaluate({ ...input, query: "é!" }), /input exceeds/);
  exports.flower_evaluate = () => maxBytes + 1;
  exports.flower_output = () => assert.fail("oversized output must not be read");
  const oversized = await loadOfflineModel(module, { maxBytes });
  assert.throws(() => oversized.evaluate(input), /output exceeds/);
});

test("a missing or rejected budget fails at load time", async (t) => {
  const { module, exports } = echoModel(t);
  exports.flower_configure = () => 0;
  await assert.rejects(loadOfflineModel(module), /refused the byte limit/);
  delete exports.flower_configure;
  await assert.rejects(loadOfflineModel(module), /Unsupported offline model ABI/);
});

test("the browser model must implement the ABI without importing host functions", async () => {
  const empty = new WebAssembly.Module(new Uint8Array(header));
  await assert.rejects(loadOfflineModel(empty), /Unsupported offline model ABI/);
  // (module (import "h" "f" (func)))
  const linked = new WebAssembly.Module(
    new Uint8Array([...header, 1, 4, 1, 96, 0, 0, 2, 7, 1, 1, 104, 1, 102, 0, 0]),
  );
  await assert.rejects(loadOfflineModel(linked), /must have no host imports/);
});

test("an aborted login never requests a model, and a failed fetch stops before compilation", async (t) => {
  const url = new URL("https://app.example/model.wasm");
  const request = t.mock.method(
    globalThis,
    "fetch",
    async () => new Response(null, { status: 404 }),
  );
  await assert.rejects(loadOfflineModel(url, { signal: AbortSignal.abort() }), {
    name: "AbortError",
  });
  assert.equal(request.mock.callCount(), 0);
  await assert.rejects(loadOfflineModel(url), /404/);
  assert.deepEqual(request.mock.calls[0].arguments, [
    url,
    { mode: "same-origin", credentials: "omit", redirect: "error" },
  ]);
});
