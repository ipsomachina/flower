import type { ClientMessage, CoordinatorMessage, WatchRequest } from "./coordinator.js";
import { subscribeModel } from "./offline-artifact.js";
import { compileModel, loadModelInstance, type ModelInstance } from "./offline-model.js";
import { type Journal, projectRoute, type Route, type RouteModel } from "./route-projection.js";
import { defaultMaxWatchEventBytes } from "./sse.js";
import { startWatch, type WatchSnapshot, type WatchSubscription, watchFailure } from "./watch.js";

type Snapshot = WatchSnapshot<unknown>;
interface Stream {
  subscribers: Set<Subscriber>;
  watch: WatchSubscription<unknown>;
  latest?: Snapshot;
}
interface Subscriber {
  send(message: CoordinatorMessage): void;
  offer(snapshot: Snapshot): void;
  finish(message: CoordinatorMessage, deliverPending: boolean): void;
}
const streams = new Map<string, Stream>();
const owners = new Map<string, { subscriber: Subscriber; seen: number }>();
// Hidden tabs can run their ping timer only once a minute. Allow for
// scheduling jitter and a missed tick before releasing a watch or model.
const subscriberTimeoutMs = 3 * 60_000;

// One connection attempt. Each subscriber reconstructs its own credentials
// and page guard on reconnect. Never merge different request bodies.
function subscribe(request: WatchRequest, subscriber: Subscriber) {
  // Older tabs omit the limit and can share the default stream.
  const { scope, url, payload, maxWatchEventBytes = defaultMaxWatchEventBytes } = request;
  const key = JSON.stringify([scope, url, payload, maxWatchEventBytes]);
  let stream = streams.get(key);
  if (!stream) {
    const subscribers = new Set<Subscriber>();
    function finish(message: CoordinatorMessage, deliverPending: boolean) {
      if (streams.get(key) === shared) streams.delete(key);
      for (const peer of subscribers) peer.finish(message, deliverPending);
    }
    const watch = startWatch<unknown, unknown>(
      (signal) =>
        fetch(url, {
          method: "POST",
          redirect: "error",
          headers: { "content-type": "application/json", accept: "text/event-stream" },
          body: payload,
          signal,
        }),
      new AbortController().signal,
      {
        onSnapshot(snapshot) {
          shared.latest = snapshot;
          for (const peer of subscribers) peer.offer(snapshot);
        },
        onError(error) {
          watch.cancel();
          const { headers, ...fields } = error;
          if ("declared" in fields) Reflect.deleteProperty(fields, "declared");
          finish(
            { type: "error", error: fields, ...(headers && { headers: [...headers] }) },
            !watchFailure(error).revoked,
          );
        },
      },
      (status) => finish({ type: "denied", status }, false),
      { maxWatchEventBytes },
    );
    const shared: Stream = { subscribers, watch };
    stream = shared;
    streams.set(key, shared);
  }
  stream.subscribers.add(subscriber);
  if (stream.latest) subscriber.offer({ ...stream.latest, reset: true });
  const active = stream;
  return () => {
    active.subscribers.delete(subscriber);
    if (!active.subscribers.size) {
      active.watch.cancel();
      if (streams.get(key) === active) streams.delete(key);
    }
  };
}

function attach(port: MessagePort) {
  let instance: ModelInstance<unknown, unknown, unknown, unknown> | undefined;
  let route: Route | undefined;
  let group: string | undefined;
  let unsubscribe: (() => void) | undefined;
  let pending: Snapshot | undefined;
  let outstanding = false;
  let expiry: ReturnType<typeof setTimeout> | undefined;
  const subscriber: Subscriber = {
    send(message) {
      port.postMessage(message);
    },
    offer(snapshot) {
      // A suspended document owes at most one acknowledgement. Later
      // snapshots are complete, so only the newest one needs to wait.
      if (outstanding) {
        pending = pending?.reset ? { ...snapshot, reset: true } : snapshot;
        return;
      }
      outstanding = true;
      subscriber.send({ type: "snapshot", snapshot });
    },
    finish(message, deliverPending) {
      // The tab closes its port on error, so a final snapshot cannot wait
      // for an acknowledgement. A refusal discards it immediately.
      if (deliverPending && pending) subscriber.send({ type: "snapshot", snapshot: pending });
      pending = undefined;
      subscriber.send(message);
    },
  };
  function release() {
    if (group && owners.get(group)?.subscriber === subscriber) owners.delete(group);
    group = undefined;
  }
  function close() {
    clearTimeout(expiry);
    unsubscribe?.();
    instance = undefined;
    route = undefined;
    release();
    port.close();
  }
  port.addEventListener("close", close);
  port.onmessageerror = close;
  port.onmessage = ({ data }: MessageEvent<ClientMessage>) => {
    switch (data.type) {
      case "model":
        if (unsubscribe) return close();
        {
          const lifetime = new AbortController();
          const { signal } = lifetime;
          const stop = subscribeModel(data.url, async (bytes) => {
            try {
              if (!bytes) throw new Error("Missing model");
              const module = await compileModel(data.url, bytes);
              const loaded = await loadModelInstance(module, {
                signal,
                maxBytes: data.maxBytes,
              });
              if (signal.aborted) return;
              instance = loaded;
              subscriber.send({ type: "loaded" });
            } catch {
              if (!signal.aborted) subscriber.send({ type: "unavailable" });
            }
          });
          unsubscribe = () => {
            lifetime.abort();
            stop();
          };
          expiry = setTimeout(close, subscriberTimeoutMs);
        }
        break;
      case "evaluate":
        if (!instance) return close();
        try {
          let value: unknown;
          if (data.operation === "route") {
            const input = data.input as { snapshot?: Route; prefix: string; journal: Journal };
            route = input.snapshot ?? route;
            if (!route) throw new Error("Missing route");
            value = projectRoute(instance as RouteModel, route, input.prefix, input.journal);
          } else if (typeof data.input === "string") {
            value = instance.evaluateJson(data.input);
          } else {
            // An older tab can join a worker installed by a newer tab.
            value = instance.evaluate(data.input as Parameters<typeof instance.evaluate>[0]);
          }
          subscriber.send({ type: "result", id: data.id, value });
        } catch (error) {
          subscriber.send({
            type: "failed",
            id: data.id,
            range: error instanceof RangeError,
            message: error instanceof Error ? error.message : "Model failed",
          });
        }
        break;
      case "clearRoute":
        route = undefined;
        break;
      case "watch":
        if (unsubscribe) return close();
        unsubscribe = subscribe(data, subscriber);
        expiry = setTimeout(close, subscriberTimeoutMs);
        break;
      case "ping":
        clearTimeout(expiry);
        expiry = setTimeout(close, subscriberTimeoutMs);
        subscriber.send({ type: "pong" });
        break;
      case "ack":
        outstanding = false;
        if (pending) subscriber.offer(pending);
        pending = undefined;
        break;
      case "dispatch": {
        if (group !== data.group) release();
        group = data.group;
        const now = performance.now();
        const owner = owners.get(group);
        const granted =
          !owner || owner.subscriber === subscriber || data.prefer || now - owner.seen >= 6000;
        if (granted) {
          owners.set(group, { subscriber, seen: now });
          clearTimeout(expiry);
          expiry = setTimeout(release, 6000);
        } else if (data.wake) owner.subscriber.send({ type: "wake" });
        subscriber.send({ type: "turn", granted });
        break;
      }
      case "release":
        release();
        break;
      case "close":
        close();
        break;
    }
  };
  subscriber.send({ type: "ready", models: true, jsonInput: true, watchEventLimit: true });
}

// Keep DOM types on the public SDK. Only this entry runs in a shared worker.
globalThis.addEventListener("connect", (event) => {
  const port = (event as MessageEvent).ports[0];
  if (port) attach(port);
});
