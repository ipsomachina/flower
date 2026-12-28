import assert from "node:assert/strict";
import test from "node:test";
import { setImmediate as settled } from "node:timers/promises";
import { createClient } from "@ipsomachina/flower-browser";
import { prepareErasure, withScopeLock } from "../dist/offline-admission.js";
import { markRevocation, refreshProjectedViews } from "../dist/offline-invalidation.js";
import { newerInHistory, offlineStore, StaleView } from "../dist/offline-store.js";
import { invalidateOfflineScope, startOfflineWatch } from "../dist/offline-watch.js";
import { credentialsUnavailable } from "../dist/watch.js";

const snapshot = (value, revision = 1n, incarnation = "1") => ({
  value,
  revision,
  history: { group: "routes", incarnation },
  reset: true,
  id: 18446744073709551615n,
});

function memoryStore(initial) {
  let generation = 1;
  let fence;
  let order;
  function erase(beforeErase) {
    order = crypto.randomUUID();
    beforeErase?.(
      true,
      () => {
        fence = order;
        return fence;
      },
      order,
    );
  }
  return {
    async ifErasureCurrent(expected, effect, expectedOrder) {
      if (expected !== fence || (expectedOrder !== undefined && expectedOrder !== (order ?? null)))
        return false;
      effect();
      return true;
    },
    entry: initial,
    async claim(scope, key) {
      return { scope, key, generation };
    },
    async current(lease) {
      return lease.generation === generation;
    },
    async ifCurrent(lease, effect) {
      if (lease.generation !== generation) return false;
      effect();
      return true;
    },
    async read(_lease, newerThan, observeOrder) {
      observeOrder?.(this.entry?.snapshot.history, this.entry?.snapshot.revision);
      if (newerThan && this.entry && !newerInHistory(this.entry.snapshot, newerThan)) return;
      return this.entry;
    },
    async save(lease, entry) {
      if (lease.generation !== generation) throw new StaleView();
      this.entry = entry;
      return true;
    },
    async invalidateView(lease, beforeErase) {
      if (lease.generation !== generation) return false;
      erase(beforeErase);
      generation++;
      this.entry = undefined;
      return true;
    },
    async invalidateScope(_scope, lease, beforeErase) {
      if (lease && lease.generation !== generation) return false;
      erase(beforeErase);
      generation++;
      this.entry = undefined;
      return true;
    },
  };
}

function openWatch(t, store, signal, key = "routes", render = () => {}, policy = {}) {
  const states = [];
  const firstState = Promise.withResolvers();
  const firstError = Promise.withResolvers();
  const errors = [];
  const storageErrors = [];
  let events;
  let accessRefused;
  const identity = new AbortController();
  const subscription = startOfflineWatch(
    "local-alice",
    key,
    identity.signal,
    () => true,
    (callbacks, denied) => {
      events = callbacks;
      accessRefused = denied;
      return { cancel() {}, latest: undefined };
    },
    {
      ...policy,
      onState: (state) => {
        states.push(state);
        firstState.resolve();
        render(state);
      },
      onError: (error, reconnecting) => {
        errors.push({ error, reconnecting });
        firstError.resolve();
      },
      onStorageError: (error) => storageErrors.push(error),
    },
    signal,
    store,
  );
  t.after(() => subscription.cancel());
  return {
    get events() {
      return events;
    },
    get accessRefused() {
      return accessRefused;
    },
    firstState: firstState.promise,
    firstError: firstError.promise,
    states,
    errors,
    storageErrors,
    identity,
    subscription,
  };
}

async function observe(t, ...args) {
  const view = openWatch(t, ...args);
  await settled();
  assert.ok(view.events, "The online watch has started");
  return view;
}

function browserLocks(t) {
  const values = new Map();
  const storage = {
    getItem: (key) => values.get(key) ?? null,
    setItem: (key, value) => values.set(key, value),
    removeItem: (key) => values.delete(key),
  };
  Object.defineProperty(globalThis, "window", {
    configurable: true,
    value: { localStorage: storage },
  });
  t.after(() => {
    delete globalThis.window;
  });
  // These schedules have at most one reader per lock. Serialize each named
  // queue independently and allow one tab to lose access to the LockManager.
  let enabled = true;
  const queues = new Map();
  const manager = {
    request(name, _options, work) {
      const current = (queues.get(name) ?? Promise.resolve()).then(work);
      queues.set(
        name,
        current.catch(() => {}),
      );
      return current;
    },
  };
  Object.defineProperty(navigator, "locks", {
    configurable: true,
    get: () => (enabled ? manager : undefined),
  });
  t.after(() => {
    delete navigator.locks;
  });
  return () => {
    enabled = false;
  };
}

async function holdScopeLock(scope) {
  const grant = Promise.withResolvers();
  const gate = Promise.withResolvers();
  const done = withScopeLock(scope, "exclusive", async () => {
    grant.resolve();
    await gate.promise;
  });
  await grant.promise;
  return async () => {
    gate.resolve();
    await done;
  };
}

function slowClaim(store) {
  const original = store.claim.bind(store);
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  store.claim = async (...args) => {
    started.resolve();
    await release.promise;
    return original(...args);
  };
  return { started: started.promise, release: release.resolve };
}

test("another deployment can log out in the same turn before the watch gets its lock", {
  timeout: 5000,
}, async (t) => {
  browserLocks(t);
  t.mock.method(offlineStore, "invalidateScope", async (_scope, _lease, beforeErase) => {
    beforeErase(true);
    return true;
  });
  const view = openWatch(t, memoryStore());
  await invalidateOfflineScope("another-deployment");
  await view.firstState;
  assert.ok(view.events);
  view.events.onSnapshot(snapshot("Alice"));
  await settled();
  assert.equal(view.states.at(-1)?.snapshot.value, "Alice");
});

test("a same-scope logout overtaking the lock request fences the old admission", {
  timeout: 5000,
}, async (t) => {
  browserLocks(t);
  const release = await holdScopeLock("local-alice");
  const store = memoryStore();
  const view = openWatch(t, store);
  // The erasing tab holds the exclusive lock; its notification is delayed.
  await store.invalidateScope(
    "local-alice",
    undefined,
    await prepareErasure("local-alice", undefined, true),
  );
  await release();
  await view.firstState;
  assert.equal(view.events, undefined);
  assert.deepEqual(view.states, [{ kind: "empty" }]);
});

test("unrelated scopes that once collided keep their own admissions", {
  timeout: 5000,
}, async (t) => {
  browserLocks(t);
  const release = await holdScopeLock("local-alice");
  const view = openWatch(t, memoryStore());
  // Both of these names mapped to bucket 1 in the 64-bucket implementation.
  t.mock.method(offlineStore, "invalidateScope", async (_scope, _lease, beforeErase) => {
    beforeErase(true);
    return true;
  });
  await invalidateOfflineScope("tenant-64");
  await release();
  await view.firstState;
  assert.ok(view.events);
});

test("an admission predating the retained erasure history stops, and a new one can watch", {
  timeout: 5000,
}, async (t) => {
  browserLocks(t);
  const release = await holdScopeLock("local-alice");
  const store = memoryStore();
  const old = openWatch(t, store);
  for (let i = 0; i < 65; i++) {
    const mark = await prepareErasure(`another-account-${i}`, undefined, true);
    mark(true);
  }
  await release();
  await old.firstState;
  assert.equal(old.events, undefined);
  assert.deepEqual(old.states, [{ kind: "empty" }]);
  assert.deepEqual(
    old.errors.map(({ error, reconnecting }) => [error.code, error.execution, reconnecting]),
    [["client_offline_view_changed", "not_started", false]],
  );
  const fresh = await observe(t, store);
  fresh.events.onSnapshot(snapshot("current"));
  await settled();
  assert.equal(fresh.states.at(-1)?.snapshot.value, "current");
});

test("a healthy admission survives another account's logout", { timeout: 5000 }, async (t) => {
  browserLocks(t);
  const store = memoryStore();
  const gate = slowClaim(store);
  const view = openWatch(t, store);
  await gate.started;
  await withScopeLock("local-karim", "exclusive", async (locked) => {
    const mark = await prepareErasure("local-karim", undefined, locked);
    mark(true);
  });
  gate.release();
  await view.firstState;
  assert.ok(view.events);
  view.events.onSnapshot(snapshot("Alice"));
  await settled();
  assert.equal(view.states.at(-1)?.snapshot.value, "Alice");
});

test("refusing another view of the same account preserves a concurrent admission", {
  timeout: 5000,
}, async (t) => {
  browserLocks(t);
  const deniedStore = memoryStore({ snapshot: snapshot("private"), confirmedAt: 1 });
  const erased = Promise.withResolvers();
  const invalidate = deniedStore.invalidateView.bind(deniedStore);
  deniedStore.invalidateView = async (...args) => {
    const removed = await invalidate(...args);
    erased.resolve(removed);
    return removed;
  };
  const denied = await observe(t, deniedStore, undefined, "profile");
  const routeStore = memoryStore();
  const gate = slowClaim(routeStore);
  const route = openWatch(t, routeStore);
  await gate.started;
  denied.accessRefused();
  assert.equal(denied.states.at(-1)?.kind, "empty");
  gate.release();
  await route.firstState;
  assert.equal(await erased.promise, true);
  assert.ok(route.events);
  assert.equal(deniedStore.entry, undefined);
  route.events.onSnapshot(snapshot("route"));
  await settled();
  assert.equal(route.states.at(-1)?.snapshot.value, "route");
});

test("a sibling view can open while a confirmed denial holds the scope lock", {
  timeout: 5000,
}, async (t) => {
  browserLocks(t);
  const denied = await observe(t, memoryStore(), undefined, "profile");
  denied.accessRefused();
  const route = openWatch(t, memoryStore());
  await route.firstState;
  assert.ok(route.events);
  assert.equal(denied.states.at(-1)?.kind, "empty");
});

test("an uncoordinated logout fences a delayed admission even if it acquires a new generation", {
  timeout: 5000,
}, async (t) => {
  const disableLocks = browserLocks(t);
  const store = memoryStore();
  const gate = slowClaim(store);
  const view = openWatch(t, store);
  await gate.started;
  // Simulate another tab without Web Locks and delay its notification.
  disableLocks();
  markRevocation();
  await withScopeLock("local-alice", "exclusive", () => store.invalidateScope("local-alice"));
  gate.release();
  await view.firstState;
  assert.equal(view.events, undefined);
  assert.deepEqual(view.states, [{ kind: "empty" }]);
  assert.equal(store.entry, undefined);
});

test("resuming with unchanged Web Storage keeps an online watch during IndexedDB failures", async (t) => {
  browserLocks(t);
  const listeners = new Map();
  window.addEventListener = (name, handler) => listeners.set(name, handler);
  window.removeEventListener = (name) => listeners.delete(name);
  for (const failure of ["claim", "current"]) {
    const store = memoryStore();
    store[failure] = async () => {
      throw new Error("IndexedDB unavailable");
    };
    const view = await observe(t, store);
    view.events.onSnapshot(snapshot("live"));
    await settled();
    listeners.get("pageshow")({ persisted: true });
    await settled();
    assert.equal(view.subscription.latest?.snapshot?.value, "live", failure);
    view.events.onSnapshot(snapshot("after resume", 2n));
    await settled();
    assert.equal(view.subscription.latest?.snapshot?.value, "after resume", failure);

    // Clearing Web Storage loses the witness that admitted this watch.
    window.localStorage.removeItem("flower.offline-revocation.v1");
    listeners.get("pageshow")({ persisted: true });
    await settled();
    assert.deepEqual(view.subscription.latest, { kind: "empty" }, failure);
    view.subscription.cancel();
  }
});

test("journal polling leaves unrelated live watches in the same scope confirmed", async (t) => {
  const store = memoryStore();
  const view = await observe(t, store, undefined, "profile");
  view.events.onSnapshot(snapshot("live"));
  await settled();
  store.entry = { snapshot: snapshot("another tab", 2n), confirmedAt: 12 };
  await refreshProjectedViews("local-alice");
  assert.equal(view.subscription.latest.kind, "confirmed");
  assert.equal(view.subscription.latest.snapshot.value, "live");
});

test("a wider cached route cannot downgrade a live result at the same revision", async (t) => {
  const store = memoryStore();
  const view = openWatch(t, store, undefined, "routes", undefined, {
    refreshOnProjection: true,
    coverage: (parcels) => parcels.length,
  });
  await view.firstState;
  view.events.onSnapshot(snapshot(["a"], 5n));
  await settled();
  store.entry = { snapshot: snapshot(["a", "b"], 5n), confirmedAt: 12 };
  await refreshProjectedViews("local-alice");
  assert.equal(view.subscription.latest.kind, "confirmed");
  assert.deepEqual(view.subscription.latest.snapshot.value, ["a"]);

  store.entry = { snapshot: snapshot([], 6n), confirmedAt: 13 };
  await refreshProjectedViews("local-alice");
  assert.equal(view.subscription.latest.kind, "cached");
  assert.deepEqual(view.subscription.latest.snapshot.value, []);
});

test("eviction clears only a superseded projection and accepts a refill at the same revision", async (t) => {
  const original = { snapshot: snapshot(["parcel"], 5n), confirmedAt: 12 };
  const store = memoryStore(original);
  const view = await observe(t, store, undefined, "routes", undefined, {
    refreshOnProjection: true,
  });
  const read = store.read.bind(store);
  let savedRevision = 5n;
  store.read = async (_lease, _newerThan, observeOrder) => {
    observeOrder(original.snapshot.history, savedRevision);
  };
  await refreshProjectedViews("local-alice");
  assert.equal(view.subscription.latest.kind, "cached");
  savedRevision = 7n;
  await refreshProjectedViews("local-alice");
  assert.equal(view.subscription.latest.kind, "empty");
  view.events.onSnapshot(snapshot(["late"], 6n));
  await settled();
  await refreshProjectedViews("local-alice");
  assert.deepEqual(
    view.states.map((state) => state.kind),
    ["cached", "empty"],
  );

  store.read = read;
  store.entry = { snapshot: snapshot([], savedRevision), confirmedAt: 13 };
  await refreshProjectedViews("local-alice");
  assert.equal(view.subscription.latest.kind, "cached");
  assert.deepEqual(view.subscription.latest.snapshot.value, []);
});

test("a peer's newer revision hides a stale route even if restoring its payload fails", async (t) => {
  for (const failure of ["read", "ifCurrent"]) {
    const store = memoryStore();
    const view = await observe(t, store, undefined, "routes", undefined, {
      refreshOnProjection: true,
    });
    view.events.onSnapshot(snapshot(["delivered"], 5n));
    await settled();
    view.events.onError({ kind: "transport" }, true);
    await settled();
    assert.equal(view.subscription.latest.kind, "cached");

    // A peer has saved the later route and can now forget its delivery receipt.
    store.entry = { snapshot: snapshot([], 7n), confirmedAt: 13 };
    const original = store[failure];
    store[failure] = async (_lease, _newerThan, observeOrder) => {
      observeOrder?.(store.entry.snapshot.history, store.entry.snapshot.revision);
      throw new Error("Cannot restore the cached payload");
    };
    await refreshProjectedViews("local-alice");
    assert.equal(view.subscription.latest.kind, "empty", failure);

    store[failure] = original;
    view.events.onSnapshot(snapshot(["late"], 6n));
    await settled();
    assert.equal(view.subscription.latest.kind, "empty");
    await refreshProjectedViews("local-alice");
    assert.equal(view.subscription.latest.kind, "cached");
    assert.deepEqual(view.subscription.latest.snapshot.value, []);
    view.subscription.cancel();
  }
});

test("a disconnect during a journal poll still retires an evicted route's old history", async (t) => {
  const store = memoryStore();
  const view = await observe(t, store, undefined, "routes", undefined, {
    refreshOnProjection: true,
  });
  view.events.onSnapshot(snapshot(["delivered"], 5n));
  await settled();
  const gate = Promise.withResolvers();
  store.read = async (_lease, _newerThan, observeOrder) => {
    observeOrder(snapshot([], 8n, "2").history, 8n);
    await gate.promise;
  };
  const poll = refreshProjectedViews("local-alice");
  view.events.onError({ kind: "transport" }, true);
  await settled();
  assert.equal(view.subscription.latest.kind, "cached");
  gate.resolve();
  await poll;
  assert.equal(view.subscription.latest.kind, "empty");
  store.save = async () => {
    throw new Error("Quota exceeded");
  };
  view.events.onSnapshot(snapshot(["late"], 7n, "2"));
  await settled();
  assert.equal(view.subscription.latest.kind, "empty");
});

for (const failure of ["read", "ifCurrent"]) {
  test(`overlapping journal polls retain the newest revision when its ${failure} fails`, async (t) => {
    const store = memoryStore();
    const view = await observe(t, store, undefined, "routes", undefined, {
      refreshOnProjection: true,
    });
    view.events.onSnapshot(snapshot(["parcel"], 5n));
    await settled();

    // Hold the first delivery while a second poll observes the newer lease.
    const check = store.ifCurrent.bind(store);
    const first = Promise.withResolvers();
    store.ifCurrent = async (...args) => {
      await first.promise;
      return check(...args);
    };
    store.entry = { snapshot: snapshot(["parcel"], 7n), confirmedAt: 12 };
    const older = refreshProjectedViews("local-alice");
    await settled();
    const second = Promise.withResolvers();
    store[failure] = async (_lease, _newerThan, observeOrder) => {
      observeOrder?.(store.entry.snapshot.history, store.entry.snapshot.revision);
      await second.promise;
      throw new Error("Cannot restore the newer payload");
    };
    store.entry = { snapshot: snapshot([], 8n), confirmedAt: 13 };
    const newer = refreshProjectedViews("local-alice");
    await settled();
    first.resolve();
    await older;
    second.resolve();
    await newer;
    assert.equal(view.subscription.latest.kind, "empty");
  });
}

test("a failed delivery check for wider coverage keeps the saved route at the same revision", async (t) => {
  const store = memoryStore({ snapshot: snapshot(["a"], 5n), confirmedAt: 12 });
  const view = await observe(t, store, undefined, "routes", undefined, {
    refreshOnProjection: true,
    coverage: (parcels) => parcels.length,
  });
  const original = view.subscription.latest;
  store.entry = { snapshot: snapshot(["a", "b"], 5n), confirmedAt: 13 };
  store.read = async (_lease, _newerThan, observeOrder) => {
    observeOrder(store.entry.snapshot.history, store.entry.snapshot.revision);
    return store.entry;
  };
  store.ifCurrent = async () => {
    throw new Error("Cannot verify the cached payload");
  };
  await refreshProjectedViews("local-alice");
  assert.equal(view.subscription.latest, original);
  assert.equal(view.storageErrors.length, 1);
});

test("an ordinary watch remembers the saved revision when it cannot display the payload", async (t) => {
  for (const reason of ["evicted", "check failed"]) {
    const saved = snapshot("saved", 7n);
    const store = memoryStore({ snapshot: saved, confirmedAt: 12 });
    if (reason === "evicted") {
      store.read = async (_lease, _newerThan, observeOrder) => {
        observeOrder(saved.history, saved.revision);
      };
    } else {
      const check = store.ifCurrent;
      store.ifCurrent = async () => {
        store.ifCurrent = check;
        throw new Error("Cannot check the cached payload");
      };
    }
    store.save = async () => {
      throw new Error("Cannot write the cache");
    };
    const { events, states } = await observe(t, store);
    events.onSnapshot(snapshot("behind", 6n));
    await settled();
    assert.deepEqual(states, [{ kind: "empty" }], reason);
    events.onSnapshot({ ...snapshot("caught up", 7n), reset: false });
    await settled();
    assert.equal(states.at(-1).snapshot.value, "caught up");
    events.onSnapshot(snapshot("new history", 1n, "2"));
    await settled();
    assert.equal(states.at(-1).snapshot.value, "new history");
  }
});

test("reopening an evicted route rejects a late reset even if the cache write fails", async (t) => {
  const store = memoryStore();
  store.read = async (_lease, _newerThan, observeOrder) => {
    observeOrder(snapshot([], 7n).history, 7n);
  };
  store.save = async () => {
    throw new DOMException("Storage full", "QuotaExceededError");
  };
  const view = await observe(t, store, undefined, "routes", undefined, {
    refreshOnProjection: true,
    matchesScope: () => true,
  });
  view.events.onSnapshot(snapshot(["late"], 6n));
  await settled();
  assert.equal(view.subscription.latest.kind, "empty");
  view.events.onSnapshot(snapshot([], 7n));
  await settled();
  assert.equal(view.subscription.latest.kind, "confirmed");
  assert.deepEqual(view.subscription.latest.snapshot.value, []);
});

test("a replacement history retires the source projection until a live reset", async (t) => {
  const store = memoryStore({ snapshot: snapshot(["source"], 5n), confirmedAt: 12 });
  const view = openWatch(t, store, undefined, "routes", undefined, { refreshOnProjection: true });
  await view.firstState;
  assert.equal(view.subscription.latest.kind, "cached");
  const replacement = { snapshot: snapshot([], 1n, "2"), confirmedAt: 13 };
  store.entry = replacement;
  await refreshProjectedViews("local-alice");
  assert.equal(view.subscription.latest.kind, "empty");
  view.events.onSnapshot({ ...snapshot(["late"], 6n), reset: false });
  await settled();
  assert.equal(view.subscription.latest.kind, "empty");
  assert.equal(store.entry, replacement);

  view.events.onSnapshot(snapshot(["destination"], 1n, "2"));
  await settled();
  assert.equal(view.subscription.latest.kind, "confirmed");
  assert.deepEqual(view.subscription.latest.snapshot.value, ["destination"]);
});

test("a replacement route's known revision survives an older reset and a failed put", async (t) => {
  const store = memoryStore({ snapshot: snapshot(["source"], 5n), confirmedAt: 12 });
  const view = await observe(t, store, undefined, "routes", undefined, {
    refreshOnProjection: true,
  });
  store.entry = { snapshot: snapshot([], 9n, "2"), confirmedAt: 13 };
  await refreshProjectedViews("local-alice");
  assert.equal(view.subscription.latest.kind, "empty");

  // A peer may already have removed a confirmation covered by revision 9.
  store.save = async () => {
    throw new Error("Cannot write the cache");
  };
  view.events.onSnapshot(snapshot(["delivered"], 7n, "2"));
  await settled();
  view.events.onSnapshot({ ...snapshot(["delivered"], 8n, "2"), reset: false });
  await settled();
  assert.equal(view.subscription.latest.kind, "empty");

  view.events.onSnapshot({ ...snapshot([], 9n, "2"), reset: false });
  await settled();
  assert.equal(view.subscription.latest.kind, "confirmed");
  assert.deepEqual(view.subscription.latest.snapshot.value, []);
});

test("a rejected route write observes a peer's history change before the next poll", async (t) => {
  const store = memoryStore();
  const view = await observe(t, store, undefined, "routes", undefined, {
    refreshOnProjection: true,
  });
  view.events.onSnapshot(snapshot(["source"], 5n));
  await settled();
  const replacement = { snapshot: snapshot(["destination"], 1n, "2"), confirmedAt: 13 };
  store.entry = replacement;
  const save = store.save;
  store.save = async () => false;
  view.events.onSnapshot({ ...snapshot(["late"], 6n), reset: false });
  await settled();
  assert.equal(view.subscription.latest.kind, "empty");
  await refreshProjectedViews("local-alice");
  assert.equal(view.subscription.latest.kind, "empty");

  store.save = save;
  view.events.onSnapshot(snapshot(["destination"], 1n, "2"));
  await settled();
  assert.equal(view.subscription.latest.kind, "confirmed");
  assert.deepEqual(view.subscription.latest.snapshot.value, ["destination"]);
});

test("a rejected route write honors a newer evicted revision before the next poll", async (t) => {
  const store = memoryStore();
  const view = await observe(t, store, undefined, "routes", undefined, {
    refreshOnProjection: true,
  });
  view.events.onSnapshot(snapshot(["parcel"], 5n));
  await settled();
  const read = store.read;
  store.read = async (_lease, _newerThan, observeOrder) => {
    observeOrder(snapshot([], 8n).history, 8n);
  };
  store.save = async () => false;
  view.events.onSnapshot({ ...snapshot(["late"], 6n), reset: false });
  await settled();
  assert.equal(view.subscription.latest.kind, "empty");

  store.save = async () => {
    throw new Error("Quota exceeded");
  };
  view.events.onSnapshot(snapshot(["still late"], 7n));
  await settled();
  assert.equal(view.subscription.latest.kind, "empty");
  store.read = read;
  store.entry = { snapshot: snapshot([], 8n), confirmedAt: 13 };
  await refreshProjectedViews("local-alice");
  assert.deepEqual(view.subscription.latest.snapshot.value, []);
});

for (const timing of ["during save", "during recovery", "after recovery"]) {
  test(`a frame that catches up ${timing} replaces a stale route even if its put fails`, async (t) => {
    const store = memoryStore({ snapshot: snapshot(["delivered"], 5n), confirmedAt: 12 });
    const view = await observe(t, store, undefined, "routes", undefined, {
      refreshOnProjection: true,
    });
    // A peer can remove the receipt as soon as it saves revision 8.
    const peer = snapshot([], 8n);
    const catchUp = () => view.events.onSnapshot({ ...snapshot([], 9n), reset: false });
    store.save = async (_lease, entry, _reset, _coverage, rejected) => {
      if (entry.snapshot.revision === 6n) {
        rejected(peer);
        return false;
      }
      throw new Error("Quota exceeded");
    };
    store.read = async (_lease, _newerThan, observeOrder) => {
      // The payload can have been evicted by the time the view tries to recover.
      observeOrder(peer.history, peer.revision);
      if (timing === "during recovery") catchUp();
    };
    view.events.onSnapshot(snapshot(["delivered"], 6n));
    if (timing === "during save") catchUp();
    await settled();
    if (timing === "after recovery") {
      assert.equal(view.subscription.latest.kind, "empty");
      catchUp();
      await settled();
    }
    assert.equal(view.subscription.latest.kind, "confirmed");
    assert.equal(view.subscription.latest.snapshot.revision, 9n);
    assert.equal(view.subscription.latest.snapshot.reset, true);
    assert.deepEqual(view.subscription.latest.snapshot.value, []);
  });
}

test("a failed reset save cannot let a poll retire the live replacement", async (t) => {
  const store = memoryStore({ snapshot: snapshot(["source"], 5n), confirmedAt: 12 });
  const view = openWatch(t, store, undefined, "routes", undefined, { refreshOnProjection: true });
  await view.firstState;
  store.save = async () => {
    throw new Error("Quota exceeded");
  };
  view.events.onSnapshot(snapshot(["destination"], 1n, "2"));
  await settled();
  // The source is still on disk.
  await refreshProjectedViews("local-alice");
  assert.equal(view.subscription.latest.kind, "confirmed");
  assert.deepEqual(view.subscription.latest.snapshot.value, ["destination"]);

  // A peer saves the same live revision. A later move back to the original
  // history must now invalidate this view, even without a payload refresh.
  const original = store.entry;
  store.entry = { snapshot: snapshot(["destination"], 1n, "2"), confirmedAt: 13 };
  await refreshProjectedViews("local-alice");
  assert.equal(view.subscription.latest.kind, "confirmed");
  store.entry = original;
  await refreshProjectedViews("local-alice");
  assert.equal(view.subscription.latest.kind, "empty");
});

test("a replacement retires an unsaved first route even if no source revision reached disk", async (t) => {
  const store = memoryStore();
  const view = await observe(t, store, undefined, "routes", undefined, {
    refreshOnProjection: true,
  });
  store.save = async () => {
    throw new Error("Quota exceeded");
  };
  view.events.onSnapshot(snapshot(["source"], 5n));
  await settled();
  view.events.onError({ kind: "transport" }, true);
  await settled();
  assert.equal(view.subscription.latest.kind, "cached");
  store.entry = { snapshot: snapshot([], 1n, "2"), confirmedAt: 13 };
  await refreshProjectedViews("local-alice");
  assert.equal(view.subscription.latest.kind, "empty");
  view.events.onSnapshot({ ...snapshot(["late"], 6n), reset: false });
  await settled();
  assert.equal(view.subscription.latest.kind, "empty");
});

test("a saved route for a different driver revokes the scope before publication or receipt removal", async (t) => {
  for (const when of ["opening", "poll", "superseded write", "receipt removal"]) {
    const saved = (driver, revision) => ({
      snapshot: snapshot({ driver }, revision),
      confirmedAt: 12,
    });
    const other = saved("Karim", 3n);
    const store = memoryStore(when === "opening" ? other : saved("Alice", 1n));
    const erase = t.mock.method(store, "invalidateScope");
    const view = openWatch(t, store, undefined, "routes", undefined, {
      refreshOnProjection: true,
      matchesScope: (value) => value.driver === "Alice",
    });
    await settled();
    if (when === "opening") {
      assert.equal(view.events, undefined, "a refused cache must not start a watch");
    } else {
      assert.equal(view.subscription.latest.snapshot.value.driver, "Alice");
      store.entry = other;
      if (when === "poll") await refreshProjectedViews("local-alice");
      if (when === "superseded write") {
        store.save = async () => false;
        view.events.onSnapshot(snapshot({ driver: "Alice" }, 2n));
      }
      if (when === "receipt removal") assert.equal(await view.subscription.isSaved(), false);
      await settled();
    }
    assert.ok(
      view.states.every((s) => s.snapshot?.value.driver !== "Karim"),
      when,
    );
    assert.equal(view.subscription.latest.kind, "empty", when);
    assert.equal(view.errors[0]?.error.code, "client_page_scope_changed", when);
    assert.equal(erase.mock.callCount(), 1, when);
    assert.equal(store.entry, undefined, when);
    view.subscription.cancel();
  }
});

test("a server response wins even while the old IndexedDB read is still pending", async (t) => {
  const old = { snapshot: snapshot(["former stop"]), confirmedAt: 12 };
  const gate = Promise.withResolvers();
  const store = memoryStore(old);
  store.read = () => gate.promise;
  const { states, events } = await observe(t, store);
  const fresh = snapshot([], 9_007_199_254_740_993n);
  events.onSnapshot(fresh);
  await settled();
  assert.deepEqual(states.at(-1)?.snapshot, fresh);
  assert.equal(states.at(-1)?.kind, "confirmed");
  assert.ok(Number.isFinite(states.at(-1).confirmedAt));
  gate.resolve(old);
  await settled();
  assert.equal(
    states.some(({ kind }) => kind === "cached"),
    false,
  );
  assert.deepEqual(store.entry, { snapshot: fresh, confirmedAt: states.at(-1).confirmedAt });
});

test("a disconnect preserves the dated view and a new history replaces the whole result", async (t) => {
  const old = {
    snapshot: snapshot([{ stop: "garden", privateNote: "old" }], 150n),
    confirmedAt: 10,
  };
  const store = memoryStore(old);
  const { states, events, errors } = await observe(t, store);
  assert.equal(states.at(-1)?.kind, "cached");
  assert.deepEqual(states.at(-1).snapshot, old.snapshot);
  assert.equal(states.at(-1).confirmedAt, old.confirmedAt);
  const offline = { kind: "transport", retryable: true };
  events.onError(offline, true);
  await settled();
  assert.deepEqual(errors, [{ error: offline, reconnecting: true }]);
  assert.deepEqual(store.entry, old);

  const changed = snapshot([{ stop: "garden" }], 1n, "2");
  events.onSnapshot(changed);
  await settled();
  assert.deepEqual(states.at(-1)?.snapshot, changed);
  assert.deepEqual(store.entry.snapshot, changed);
  const confirmedAt = states.at(-1).confirmedAt;
  events.onError(offline, true);
  await settled();
  assert.equal(states.at(-1)?.kind, "cached");
  assert.equal(states.at(-1).confirmedAt, confirmedAt);
  assert.deepEqual(store.entry.snapshot, changed);
  const empty = snapshot(null, 2n, "2");
  events.onSnapshot(empty);
  await settled();
  assert.equal(states.at(-1)?.kind, "confirmed");
  assert.deepEqual(store.entry.snapshot, empty);
});

test("a reconnect reset never reconfirms an in-flight value from the lost connection", async (t) => {
  const store = memoryStore();
  const gate = Promise.withResolvers();
  const write = store.save.bind(store);
  store.save = async (lease, entry) => {
    await gate.promise;
    return write(lease, entry);
  };
  const { states, events } = await observe(t, store);
  events.onSnapshot(snapshot(["reassigned"], 99n));
  events.onError({ kind: "transport", retryable: true }, true);
  events.onSnapshot(snapshot([], 1n, "2"));
  gate.resolve();
  await settled();
  assert.deepEqual(
    states.filter((s) => s.kind === "confirmed").map((s) => s.snapshot.value),
    [[]],
  );
  assert.deepEqual(store.entry.snapshot.value, []);
});

test("catching up after a stale reset cannot reconfirm a delayed pre-disconnect write", async (t) => {
  const store = memoryStore();
  const gate = Promise.withResolvers();
  const save = store.save.bind(store);
  store.save = async (...args) => {
    await gate.promise;
    return save(...args);
  };
  const { states, events } = await observe(t, store);
  events.onSnapshot(snapshot("previous", 9n));
  events.onError({ kind: "transport", retryable: true }, true);
  events.onSnapshot(snapshot("behind", 8n));
  events.onSnapshot({ ...snapshot("current", 10n), reset: false });
  gate.resolve();
  await settled();
  assert.deepEqual(
    states.filter((s) => s.kind === "confirmed").map((s) => s.snapshot.value),
    ["current"],
  );
});

test("a fenced subscription drops server diagnostics even before its invalidation notice arrives", async (t) => {
  for (const error of [
    { kind: "business", status: 422, details: { stop: "private address" } },
    { kind: "authorization", status: 403, details: { stop: "private address" } },
  ]) {
    const store = memoryStore();
    const { errors, events, states } = await observe(t, store);
    events.onSnapshot(snapshot(["Alice"]));
    await settled();
    await store.invalidateScope("local-alice"); // The notification to this tab is still delayed.
    events.onError(error, false);
    await settled();
    assert.deepEqual(errors, [], error.kind);
    assert.equal(states.at(-1)?.kind, "empty");
  }
});

test("repeated disconnects share one pending generation check while both stores are unavailable", async (t) => {
  const store = memoryStore();
  const { states, errors, events } = await observe(t, store);
  events.onSnapshot(snapshot("last confirmed"));
  await settled();
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const healthy = store.ifCurrent.bind(store);
  let attempts = 0;
  store.ifCurrent = async () => {
    attempts++;
    throw new Error("Cannot check generation");
  };
  for (let i = 0; i < 10; i++) events.onError({ kind: "transport", message: String(i) }, true);
  await settled();
  assert.equal(attempts, 1);
  assert.deepEqual(errors, []);
  store.ifCurrent = healthy;
  t.mock.timers.tick(100);
  await settled();
  assert.equal(states.at(-1)?.kind, "cached");
  assert.deepEqual(
    errors.map(({ error }) => error.message),
    ["0", "9"],
  );
});

test("the most recent confirmation survives a burst while the first write is blocked", async (t) => {
  const store = memoryStore();
  const write = store.save.bind(store);
  const gate = Promise.withResolvers();
  const following = Promise.withResolvers();
  let calls = 0;
  store.save = async (lease, entry) => {
    calls++;
    if (calls === 1) await gate.promise;
    if (calls === 2) await following.promise;
    return write(lease, entry);
  };
  const { events, states } = await observe(t, store);
  events.onSnapshot(snapshot(1));
  await settled();
  assert.equal(calls, 1, "The leading write is in flight");
  for (let id = 2; id <= 32; id++) events.onSnapshot({ ...snapshot(id, BigInt(id)), reset: false });
  gate.resolve();
  await settled();
  assert.equal(states.at(-1)?.snapshot?.value, 1, "The UI progresses while the next write waits");
  following.resolve();
  await settled();
  assert.equal(states.at(-1)?.snapshot.value, 32);
  assert.equal(store.entry.snapshot.value, 32);
  assert.ok(calls < 32, `Expected coalesced writes, saw ${calls}`);
});

test("leaving the view drains a value received before cancellation without more UI callbacks", async (t) => {
  const store = memoryStore();
  const gate = Promise.withResolvers();
  const write = store.save.bind(store);
  store.save = async (lease, entry) => {
    await gate.promise;
    return write(lease, entry);
  };
  const { events, states, subscription } = await observe(t, store);
  events.onSnapshot(snapshot("first", 10n));
  events.onSnapshot(snapshot("last received", 11n));
  subscription.cancel();
  events.onSnapshot(snapshot("late", 12n));
  const rendered = states.length;
  gate.resolve();
  await settled();
  assert.equal(store.entry.snapshot.value, "last received");
  assert.equal(subscription.latest, undefined);
  assert.equal(states.length, rendered);
});

test("coalescing keeps the reset baseline even when the final wire snapshot is not a reset", async (t) => {
  const store = memoryStore();
  const gate = Promise.withResolvers();
  let started = false;
  store.save = async (_lease, entry, resetBaseline) => {
    if (!started) {
      started = true;
      await gate.promise;
    }
    if (store.entry && entry.snapshot.revision < store.entry.snapshot.revision && !resetBaseline) {
      return false;
    }
    store.entry = entry;
    return true;
  };
  const { events, states } = await observe(t, store);
  events.onSnapshot(snapshot(["old"], 50n));
  await settled();
  events.onSnapshot(snapshot([], 1n, "2"));
  events.onSnapshot({ ...snapshot(["new"], 2n, "2"), reset: false });
  gate.resolve();
  await settled();
  assert.equal(states.at(-1)?.kind, "confirmed");
  assert.deepEqual(store.entry.snapshot.value, ["new"]);
  assert.equal(store.entry.snapshot.reset, false);
});

test("a superseded same-history response cannot replace the newer view on screen", async (t) => {
  const current = { snapshot: snapshot("fresh", 5n), confirmedAt: 123 };
  const store = memoryStore(current);
  store.save = async () => false; // Another tab already saved the newer revision.
  const { events, states } = await observe(t, store);
  events.onSnapshot({ ...snapshot("older", 4n), reset: false });
  await settled();
  assert.equal(store.entry, current);
  assert.deepEqual(states.at(-1)?.snapshot, current.snapshot);
  assert.equal(
    states.some((s) => s.snapshot?.value === "older"),
    false,
  );
});

test("retiring a receipt requires a saved payload covering the displayed history", async (t) => {
  const store = memoryStore({ snapshot: snapshot("route", 5n), confirmedAt: 123 });
  const { subscription } = await observe(t, store);
  assert.equal(await subscription.isSaved(), true);
  store.entry = { snapshot: snapshot("updated", 6n), confirmedAt: 124 };
  assert.equal(await subscription.isSaved(), true);
  store.entry = { snapshot: snapshot("replaced", 7n, "2"), confirmedAt: 125 };
  assert.equal(await subscription.isSaved(), false);
  store.entry = { snapshot: snapshot("older", 4n), confirmedAt: 126 };
  assert.equal(await subscription.isSaved(), false);
  store.entry = undefined;
  assert.equal(await subscription.isSaved(), false);
  subscription.cancel();
  assert.equal(await subscription.isSaved(), false);
});

test("an evicted or unreadable cache cannot clear the last live result after a superseded write", async (t) => {
  for (const unreadable of [false, true]) {
    const store = memoryStore();
    const { states, events, subscription } = await observe(t, store);
    events.onSnapshot(snapshot(["last accepted"], 5n));
    await settled();
    const previous = states.at(-1);
    store.save = async () => false; // Another tab is already ahead of this stream.
    store.read = async () => {
      if (unreadable) throw new Error("IndexedDB temporarily unavailable");
      return undefined;
    };
    events.onSnapshot({ ...snapshot(["superseded"], 6n), reset: false });
    await settled();
    assert.deepEqual(states.at(-1), previous);
    subscription.cancel();
  }
});

test("an unreadable peer baseline cannot be bypassed by a subsequent failed put", async (t) => {
  for (const missing of ["evicted", "unreadable"]) {
    const store = memoryStore();
    const { states, events, subscription } = await observe(t, store);
    events.onSnapshot(snapshot("last displayed", 1n));
    await settled();
    // A peer established another history or a higher revision. It rejected
    // this ordinary write before touching the payload.
    const save = store.save.bind(store);
    store.save = async () => false;
    store.read = async () => {
      if (missing === "unreadable") throw new Error("IndexedDB read failed");
      return undefined;
    };
    events.onSnapshot({ ...snapshot("rejected", 2n), reset: false });
    await settled();

    const failed = async () => {
      throw new Error("Unavailable during write");
    };
    store.save = failed;
    events.onSnapshot({ ...snapshot("retired rows", 3n), reset: false });
    await settled();
    assert.equal(states.at(-1)?.snapshot?.value, "last displayed", missing);
    if (missing === "evicted") {
      // A reconnect reset establishes a new baseline even while the put fails.
      events.onSnapshot(snapshot("reconnected", 1n, "2"));
      events.onSnapshot({ ...snapshot("fresh", 2n, "2"), reset: false });
    } else {
      // The original stream may also catch up in the peer's history.
      store.save = save;
      events.onSnapshot({ ...snapshot("caught up", 20n), reset: false });
      await settled();
      store.save = failed;
      events.onSnapshot({ ...snapshot("fresh", 21n), reset: false });
    }
    await settled();
    assert.equal(states.at(-1)?.snapshot?.value, "fresh", missing);
    subscription.cancel();
  }
});

test("a failed put cannot display an older revision in the same history over a known server result", async (t) => {
  const store = memoryStore();
  const { states, events } = await observe(t, store);
  events.onSnapshot(snapshot("current", 10n));
  await settled();
  store.save = async () => {
    throw new DOMException("Storage full", "QuotaExceededError");
  };
  events.onSnapshot({ ...snapshot("older", 9n), reset: false });
  await settled();
  assert.equal(states.at(-1)?.snapshot.value, "current");
  events.onSnapshot(snapshot("late reset", 9n));
  await settled();
  assert.equal(states.at(-1)?.snapshot.value, "current");
  events.onSnapshot(snapshot("new baseline", 1n, "2"));
  await settled();
  assert.equal(states.at(-1)?.snapshot.value, "new baseline");
});

test("an aborted read transaction cannot undo or repeat an already delivered state", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const current = { snapshot: snapshot("saved"), confirmedAt: 123 };
  const store = memoryStore(current);
  store.ifCurrent = async (_lease, effect) => {
    effect();
    throw new Error("Transaction aborted after its read");
  };
  const { states, events, storageErrors } = await observe(t, store);
  assert.deepEqual(
    states.map((state) => state.kind),
    ["cached"],
  );
  events.onSnapshot(snapshot("online", 2n));
  await settled();
  t.mock.timers.tick(100);
  await settled();
  assert.deepEqual(
    states.map((state) => state.kind),
    ["cached", "confirmed"],
  );
  assert.ok(storageErrors.length > 0);
});

test("both unopenable storage and a failed put are reported while watch stays online", async (t) => {
  for (const [operation, name] of [
    ["claim", "SecurityError"],
    ["save", "QuotaExceededError"],
  ]) {
    const store = memoryStore();
    store[operation] = async () => {
      throw new DOMException("Storage unavailable", name);
    };
    const { states, storageErrors, events, subscription } = await observe(t, store);
    events.onSnapshot(snapshot("live"));
    await settled();
    assert.equal(states.at(-1)?.kind, "confirmed", name);
    assert.equal(states.at(-1).snapshot.value, "live");
    assert.ok(storageErrors.length > 0, name);
    assert.equal(store.entry, undefined);
    subscription.cancel();
  }
});

test("a confirmed denial clears the view and suppresses a late read and callback", async (t) => {
  const old = { snapshot: snapshot(["private"]), confirmedAt: 123 };
  const store = memoryStore(old);
  const gate = Promise.withResolvers();
  store.read = () => gate.promise;
  const { states, events, errors } = await observe(t, store);
  const denied = { kind: "authorization", status: 403, code: "forbidden" };
  events.onError(denied, false);
  events.onSnapshot(snapshot(["late"]));
  gate.resolve(old);
  await settled();
  assert.equal(store.entry, undefined);
  assert.deepEqual(errors, [{ error: denied, reconnecting: false }]);
  assert.ok(states.length > 0);
  assert.ok(states.every(({ kind }) => kind === "empty"));
});

test("denial headers clear and erase immediately while the detailed error body is outstanding", async (t) => {
  const old = { snapshot: snapshot("private"), confirmedAt: 123 };
  const gate = Promise.withResolvers();
  const store = memoryStore(old);
  store.read = () => gate.promise;
  const erase = t.mock.method(store, "invalidateView");
  const { accessRefused, events, states, errors } = await observe(t, store);
  accessRefused();
  assert.deepEqual(states, [{ kind: "empty" }]);
  gate.resolve(old);
  events.onSnapshot(snapshot("late"));
  await settled();
  assert.equal(store.entry, undefined);
  assert.deepEqual(errors, []);
  const details = { kind: "authorization", status: 403, code: "forbidden", message: "Denied" };
  events.onError(details, false);
  await settled();
  assert.equal(erase.mock.callCount(), 1);
  assert.deepEqual(states, [{ kind: "empty" }]);
  assert.deepEqual(errors, [{ error: details, reconnecting: false }]);
});

test("a denial body delayed past a logout is reported only for an unaffected scope", {
  timeout: 5000,
}, async (t) => {
  browserLocks(t);
  for (const affected of [false, true]) {
    const view = await observe(t, memoryStore());
    view.accessRefused();
    await withScopeLock("local-alice", "shared", async () => {});
    const changed = affected ? "local-alice" : "another-account";
    await withScopeLock(changed, "exclusive", async (locked) => {
      const mark = await prepareErasure(changed, undefined, locked);
      mark(true);
    });
    const details = { kind: "authorization", status: 403, details: { stop: "private address" } };
    view.events.onError(details, false);
    if (!affected) await view.firstError;
    // The observer's shared lock must finish checking the final error body.
    await settled();
    await withScopeLock("local-alice", "exclusive", async () => {});
    assert.deepEqual(view.errors, affected ? [] : [{ error: details, reconnecting: false }]);
    view.subscription.cancel();
  }
});

test("a matching cross-tab logout suppresses a late 403 body when Web Storage is blocked", {
  timeout: 5000,
}, async (t) => {
  browserLocks(t);
  Object.defineProperty(window, "localStorage", {
    get() {
      throw new DOMException("Storage blocked", "SecurityError");
    },
  });
  const original = globalThis.BroadcastChannel;
  let channel;
  globalThis.BroadcastChannel = class {
    constructor() {
      channel = this;
    }
    postMessage() {}
    close() {}
  };
  t.after(() => {
    globalThis.BroadcastChannel = original;
  });
  const details = { kind: "authorization", status: 403, details: { stop: "private address" } };
  for (const [notice, allowed] of [
    [undefined, true],
    [{ scope: "local-karim" }, true],
    [{ scope: "local-alice", key: "another-view" }, true],
    [{ scope: "local-alice" }, false],
  ]) {
    const view = await observe(t, memoryStore());
    view.accessRefused();
    // The local erase has completed; its detailed HTTP body is still delayed.
    await withScopeLock("local-alice", "shared", async () => {});
    if (notice) channel.onmessage({ data: notice });
    view.events.onError(details, false);
    await settled();
    await withScopeLock("local-alice", "exclusive", async () => {});
    assert.deepEqual(view.errors, allowed ? [{ error: details, reconnecting: false }] : []);
    view.subscription.cancel();
  }
});

test("unobserved disconnects check storage only when they downgrade a confirmed view", async (t) => {
  const store = memoryStore();
  const checked = t.mock.method(store, "ifCurrent");
  const states = [];
  let events;
  const subscription = startOfflineWatch(
    "local-alice",
    "routes",
    new AbortController().signal,
    () => true,
    (observer) => {
      events = observer;
      return { cancel() {}, latest: undefined };
    },
    {
      onState: (state) => states.push(state.kind),
    },
    undefined,
    store,
  );
  t.after(() => subscription.cancel());
  await settled();
  const disconnect = () => events.onError({ kind: "transport" }, true);
  disconnect();
  await settled();
  assert.equal(checked.mock.callCount(), 0);
  events.onSnapshot(snapshot("live"));
  await settled();
  const checksForLiveState = checked.mock.callCount();
  for (let i = 0; i < 10; i++) disconnect();
  await settled();
  disconnect();
  await settled();
  assert.equal(checked.mock.callCount(), checksForLiveState + 1);
  assert.deepEqual(states, ["empty", "confirmed", "cached"]);
});

test("unmounting on access denial cannot cancel a pending erase for an unleased view", async (t) => {
  const store = memoryStore({ snapshot: snapshot("private"), confirmedAt: 123 });
  const gate = Promise.withResolvers();
  store.claim = async () => {
    throw new Error("Cannot open IndexedDB yet");
  };
  store.invalidateUnleased = async (_scope, _key, stillCurrent, beforeErase) => {
    await gate.promise;
    if (!stillCurrent()) return false;
    beforeErase(true);
    store.entry = undefined;
    return true;
  };
  let unmount;
  const { subscription, accessRefused, errors } = await observe(
    t,
    store,
    undefined,
    "routes",
    (state) => {
      if (state.kind === "empty") unmount?.();
    },
  );
  unmount = () => subscription.cancel();
  accessRefused();
  gate.resolve();
  await settled();
  assert.equal(store.entry, undefined);
  assert.equal(subscription.latest, undefined);
  assert.deepEqual(errors, []);
});

test("a terminal protocol error preserves the last view and ignores late stream callbacks", async (t) => {
  const store = memoryStore();
  const { events, states, errors } = await observe(t, store);
  events.onSnapshot(snapshot("last confirmed"));
  await settled();
  const terminal = { kind: "invalid-response", retryable: false };
  events.onError(terminal, false);
  events.onSnapshot(snapshot("late"));
  await settled();
  assert.equal(states.at(-1)?.kind, "cached");
  assert.equal(states.at(-1)?.snapshot.value, "last confirmed");
  assert.equal(store.entry.snapshot.value, "last confirmed");
  assert.deepEqual(errors, [{ error: terminal, reconnecting: false }]);
});

test("a fenced lease suppresses a late source event before the invalidation notification", async (t) => {
  const store = memoryStore();
  const { events, states } = await observe(t, store);
  await store.invalidateScope("local-alice");
  events.onSnapshot(snapshot("previous session"));
  await settled();
  assert.equal(store.entry, undefined);
  assert.ok(states.every(({ kind }) => kind === "empty"));
});

test("abort suppresses all late reads, callbacks and writes", async (t) => {
  const user = new AbortController();
  const gate = Promise.withResolvers();
  const store = memoryStore();
  store.read = () => gate.promise;
  const { events, states } = await observe(t, store, user.signal);
  user.abort();
  events.onSnapshot(snapshot("aborted"));
  gate.resolve({ snapshot: snapshot("old"), confirmedAt: 1 });
  await settled();
  assert.equal(
    states.some(({ kind }) => kind !== "empty"),
    false,
  );
  assert.equal(store.entry, undefined);
});

test("only the configured driver refusal invalidates a paged view's whole scope", async (t) => {
  for (const [policy, code, revoked] of [
    [{ scopeChangeCode: "DRIVER_CHANGED" }, "DRIVER_CHANGED", true],
    [{ scopeChangeCode: "DRIVER_CHANGED" }, "INVALID_ARGUMENT", false],
    [{}, "DRIVER_CHANGED", false],
  ]) {
    const store = memoryStore({ snapshot: snapshot("private route"), confirmedAt: 123 });
    const erase = t.mock.method(store, "invalidateScope");
    const view = await observe(t, store, undefined, "routes", undefined, policy);
    view.events.onError({ kind: "business", status: 422, code }, false);
    await settled();
    assert.equal(erase.mock.callCount(), Number(revoked));
    assert.equal(view.subscription.latest.kind, revoked ? "empty" : "cached");
    assert.equal(store.entry === undefined, revoked);
    view.subscription.cancel();
  }
});

test("watch_scope_changed fences all watches in the old scope before a late callback", async (t) => {
  const store = memoryStore();
  const scopeInvalidation = t.mock.method(store, "invalidateScope");
  const sibling = await observe(t, store, undefined, "another-query");
  const { events, states } = await observe(t, store);
  events.onSnapshot(snapshot("Alice"));
  await settled();
  events.onError(
    { kind: "server", origin: "host", status: 503, code: "watch_scope_changed" },
    false,
  );
  await settled();
  assert.equal(scopeInvalidation.mock.callCount(), 1);
  assert.equal(store.entry, undefined);
  const mark = states.length;
  sibling.events.onSnapshot(snapshot("late result from another query"));
  events.onSnapshot(snapshot("old scope"));
  await settled();
  assert.ok(sibling.states.every(({ kind }) => kind === "empty"));
  assert.ok(states.slice(mark).every(({ kind }) => kind === "empty"));
  assert.equal(states.at(-1)?.kind, "empty");
  assert.equal(store.entry, undefined);
});

test("a provider failure during offline admission clears the view without opening a stream", async (t) => {
  const store = memoryStore({ snapshot: snapshot("private route"), confirmedAt: 123 });
  const gate = slowClaim(store);
  const view = openWatch(t, store);
  await gate.started;
  view.identity.abort(credentialsUnavailable);
  gate.release();
  await settled();
  assert.equal(view.events, undefined);
  assert.deepEqual(view.states, [{ kind: "empty" }]);
  assert.deepEqual(view.subscription.latest, { kind: "empty" });
  assert.equal(view.errors.length, 1);
  assert.equal(view.errors[0].error.code, "client_credentials_unavailable");
  assert.equal(store.entry.snapshot.value, "private route");
});

test("offline watches retain the HTTP status when a refusal exceeds the watch budget", async (t) => {
  const store = memoryStore();
  for (const [name, method] of Object.entries(store)) {
    if (typeof method === "function") t.mock.method(offlineStore, name, method.bind(store));
  }
  const app = createClient({
    endpoint: "https://flower.test",
    db: "db",
    module: "test",
    maxWatchEventBytes: 32,
    fetch: async () =>
      Response.json({ ok: false, code: "unauthorized", message: "denied" }, { status: 403 }),
  });
  const errors = [];
  const sub = app.watchOffline(
    "routes",
    {},
    {
      scope: { account: "opaque-a" },
      version: "v1",
      onState() {},
      onError: (error, retry) => errors.push([error.kind, error.status, retry]),
    },
  );
  t.after(() => sub.cancel());
  await settled();
  assert.deepEqual(errors, [["invalid-response", 403, false]]);
  assert.equal(sub.latest.kind, "empty");
});

test("offline watches clear private data together and report only the local provider diagnostic", async (t) => {
  const store = memoryStore();
  for (const [name, method] of Object.entries(store)) {
    if (typeof method === "function") t.mock.method(offlineStore, name, method.bind(store));
  }
  let unavailable = false;
  const app = createClient({
    endpoint: "https://flower.test",
    db: "db",
    module: "test",
    credentials() {
      if (unavailable) throw new Error("private provider exception");
      return { bearer: "private token" };
    },
    fetch: async () =>
      new Response(
        new ReadableStream({
          start(controller) {
            controller.enqueue(
              new TextEncoder().encode(
                'event: snapshot\ndata: {"value":"private route","revision":1}\n\n',
              ),
            );
          },
        }),
        { headers: { "content-type": "text/event-stream" } },
      ),
  });
  const options = { scope: { account: "opaque-a" }, version: "v1", onState() {} };
  const errors = [];
  let peer;
  let peerDuringAbort;
  const first = app.watchOffline(
    "routes",
    {},
    {
      ...options,
      onError(error, reconnecting) {
        peerDuringAbort = peer.latest;
        errors.push({ error, reconnecting, latest: first.latest });
      },
    },
  );
  peer = app.watchOffline(
    "routes",
    {},
    {
      ...options,
      onError: (error, reconnecting) => errors.push({ error, reconnecting, latest: peer.latest }),
    },
  );
  const cancelled = app.watchOffline("routes", {}, { ...options, onError: assert.fail });
  cancelled.cancel();
  t.after(() => {
    first.cancel();
    peer.cancel();
  });
  await settled();
  assert.equal(first.latest.snapshot.value, "private route");
  assert.equal(peer.latest.snapshot.value, "private route");
  unavailable = true;
  await assert.rejects(app.query("routes", {}), /private provider exception/);
  await settled();
  assert.equal(peerDuringAbort, undefined);
  assert.equal(errors.length, 2);
  for (const item of errors) {
    assert.deepEqual(item, {
      error: {
        kind: "authorization",
        code: "client_credentials_unavailable",
        message: "Application credentials are unavailable",
        execution: "not_started",
        retryable: false,
      },
      reconnecting: false,
      latest: { kind: "empty" },
    });
  }
  assert.equal(store.entry.snapshot.value, "private route");
});

test("rotating a credential reuses the same local view and the exact serialized request arguments", async (t) => {
  let bearer = "first-user-credential";
  const store = memoryStore();
  for (const [name, method] of Object.entries(store)) {
    if (typeof method === "function") t.mock.method(offlineStore, name, method.bind(store));
  }
  const watched = [];
  const client = createClient({
    endpoint: "https://flower.test",
    db: "db",
    module: "tasks",
    credentials: () => ({ bearer }),
    fetch: async (_url, init) => {
      const payload = JSON.parse(init.body);
      watched.push(payload);
      if (watched.length > 1) throw new TypeError("disconnected");
      const data = new TextEncoder().encode(
        'event: snapshot\ndata: {"value":["stop"],"revision":1}\n\n',
      );
      return new Response(
        new ReadableStream({
          start(controller) {
            controller.enqueue(data);
          },
        }),
        { headers: { "content-type": "text/event-stream" } },
      );
    },
  });
  const firstStates = [];
  const options = { scope: { account: "opaque-a" }, version: "v1" };
  let reads = 0;
  const args = {
    get take() {
      return ++reads;
    },
  };
  const first = client.watchOffline("routes", args, {
    ...options,
    onState: (state) => firstStates.push(state),
    onStorageError: assert.fail,
  });
  t.after(() => first.cancel());
  await settled();
  assert.equal(reads, 1, "The network request and view key share the same wire arguments");
  assert.deepEqual(watched[0].args, { take: 1 });
  assert.equal(firstStates.at(-1)?.kind, "confirmed");
  bearer = "second-user-credential";
  const reopened = [];
  const second = client.watchOffline(
    "routes",
    { take: 1 },
    {
      ...options,
      onState: (state) => reopened.push(state),
      onStorageError: assert.fail,
    },
  );
  t.after(() => second.cancel());
  await settled();
  assert.deepEqual(watched[1].credentials, { bearer });
  assert.equal(firstStates.at(-1)?.kind, "empty");
  assert.deepEqual(reopened.at(-1)?.snapshot.value, ["stop"]);
  assert.equal(reopened.at(-1)?.kind, "cached");
  const claimCalls = offlineStore.claim.mock.calls;
  assert.equal(claimCalls.length, 2);
  const [firstAddress, repeatedAddress] = claimCalls.map(({ arguments: [scope, key] }) => [
    scope,
    key,
  ]);
  assert.deepEqual(firstAddress, repeatedAddress);
  assert.doesNotMatch(JSON.stringify(claimCalls[0].arguments), /credential/);
});

test("an opted-in offline watch persists complete views and never uses a disk ID as a live base", async (t) => {
  const cached = { snapshot: snapshot(["disk"]), confirmedAt: 0 };
  const store = memoryStore(cached);
  for (const [name, method] of Object.entries(store)) {
    if (typeof method === "function") t.mock.method(offlineStore, name, method.bind(store));
  }
  const sources = [];
  const modes = [];
  const app = createClient({
    endpoint: "https://flower.test",
    db: "db",
    module: "test",
    fetch: async (_url, init) => {
      modes.push(JSON.parse(init.body).deltas);
      return new Response(
        new ReadableStream({
          start(controller) {
            sources.push((text) => controller.enqueue(new TextEncoder().encode(text)));
          },
        }),
        { headers: { "content-type": "text/event-stream" } },
      );
    },
  });
  const errors = [],
    states = [];
  const sub = app.watchOffline(
    "rows",
    {},
    {
      scope: { account: "test" },
      version: "v1",
      deltas: true,
      onState: (state) => states.push(state),
      onError: (error, retry) => errors.push([error.kind, retry]),
      onStorageError: assert.fail,
    },
  );
  t.after(() => sub.cancel());
  await settled();
  assert.equal(sub.latest.kind, "cached");
  sources[0](
    'event: patch\ndata: {"revision":1,"id":2,"base":18446744073709551615,"patch":[{"op":"add","path":"/-","value":"forbidden"}]}\n\n',
  );
  await settled();
  assert.deepEqual(errors, [["invalid-response", true]]);
  assert.deepEqual(modes, [true, true]);
  assert.equal(sub.latest.kind, "cached");
  assert.deepEqual(store.entry, cached);
  sources[1](
    'event: snapshot\ndata: {"revision":2,"id":7,"history":{"group":"routes","incarnation":"1"},"value":["full"]}\n\n',
  );
  await settled();
  assert.deepEqual(sub.latest.snapshot.value, ["full"]);
  sources[1](
    'event: patch\ndata: {"revision":2,"id":9,"base":7,"patch":[{"op":"add","path":"/-","value":"delta"}]}\n\n',
  );
  await settled();
  assert.equal(sub.latest.kind, "confirmed");
  assert.deepEqual(store.entry.snapshot, {
    value: ["full", "delta"],
    id: 9n,
    revision: 2n,
    reset: false,
    history: { group: "routes", incarnation: "1" },
  });
  assert.deepEqual(
    states.filter((s) => s.kind === "confirmed").map((s) => s.snapshot.value),
    [["full"], ["full", "delta"]],
  );
});

test("a patched route head supersedes a pending download before the model sees it", async (t) => {
  const { createPagingClient } = await import("../dist/client.js");
  const store = memoryStore();
  for (const [name, method] of Object.entries(store)) {
    if (typeof method === "function") t.mock.method(offlineStore, name, method.bind(store));
  }
  const old = Promise.withResolvers();
  let send;
  const app = createPagingClient({
    endpoint: "https://flower.test",
    db: "db",
    module: "test",
    credentials: () => "alice",
    fetch: async (_url, init) => {
      const body = JSON.parse(init.body);
      assert.equal(body.deltas, true);
      assert.equal(body.credentials, "alice");
      return new Response(
        new ReadableStream({
          start(controller) {
            send = (type, data) =>
              controller.enqueue(
                new TextEncoder().encode(`event: ${type}\ndata: ${JSON.stringify(data)}\n\n`),
              );
          },
        }),
        { headers: { "content-type": "text/event-stream" } },
      );
    },
  });
  const published = [];
  const sub = app.watchOfflinePages("route_page", () => ({ limit: 1 }), {
    scope: { account: "alice" },
    version: "view",
    cacheArgs: {},
    requireCredentials: true,
    deltas: true,
    pageTimeoutMs: 1000,
    retryDelayMs: 5,
    maxRetryDelayMs: 50,
    collect: async (first) => (first.cursor ? old.promise : first.parcels),
    onState(view) {
      if (view.snapshot) published.push(view.snapshot.value);
    },
    onError: assert.fail,
    onStorageError: assert.fail,
  });
  t.after(() => sub.cancel());
  await settled();
  const history = { group: "routes", incarnation: "1" };
  send("snapshot", {
    revision: 1,
    id: 1,
    history,
    value: { version: "old", cursor: "more", parcels: ["A"] },
  });
  await settled();
  assert.deepEqual(published, []);
  send("patch", {
    revision: 2,
    id: 2,
    base: 1,
    history,
    patch: [
      { op: "replace", path: "/cursor", value: null },
      { op: "replace", path: "/version", value: "new" },
      { op: "replace", path: "/parcels/0", value: "B" },
    ],
  });
  await settled();
  old.resolve(["A", "stale"]);
  await settled();
  assert.deepEqual(published, [["B"]]);
  assert.deepEqual(store.entry.snapshot.value, ["B"]);
});
