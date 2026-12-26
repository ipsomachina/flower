// Served only by the integration harness. Both imports come from the installed archive.
import { createActionQueue } from "/sdk/actions.js";
import { mountDeliveryScreen } from "/sdk/mark-delivered.js";

const route = new URL(location.href);
const phase = route.searchParams.get("phase");
const slot = route.searchParams.get("slot");
const run = route.searchParams.get("run");
async function report(event, data = {}) {
  const res = await fetch(`/matrix/report?run=${run}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ event, data, phase, slot }),
  });
  if (!res.ok) throw new Error("matrix report failed");
}

async function until(read, label) {
  const start = performance.now();
  do {
    const value = await read();
    if (value) return value;
    await new Promise((resolve) => setTimeout(resolve, 100));
  } while (performance.now() - start < 30_000);
  throw new Error(`Timed out waiting for ${label}`);
}

async function main() {
  const config = await (await fetch(`/matrix/config?run=${run}`, { cache: "no-store" })).json();
  const login = { account: "A", organization: run, credentials: config.credential };
  const options = {
    endpoint: new URL("/a/", location.origin),
    db: "sdk",
    module: "routes",
    contract: "routes-delivery-v2",
    session: () => login,
    signal: new AbortController().signal,
  };
  const queue = createActionQueue(options);
  queue.pause();
  const alias = "mark_delivered";
  const { parcel, id, scenario } = config;
  const get = () => queue.get(alias, id);
  if (phase === "record") {
    const root = document.querySelector("main");
    const screen = mountDeliveryScreen(root, options);
    const item = () =>
      [...root.querySelectorAll("ul:first-of-type > li")].find((li) =>
        li.textContent.includes(parcel),
      );
    const button = () => item()?.querySelector("button:enabled");
    await until(button, "delivery button on Alice's actual route");
    await report("disconnect");
    const unreachable = await fetch("/a/v1/retry?db=sdk", { cache: "no-store" }).then(
      () => false,
      () => true,
    );
    if (!unreachable) throw new Error("Flower endpoint remained reachable");
    const target = await until(button, "offline delivery button");
    target.scrollIntoView({ block: "center" });
    const box = target.getBoundingClientRect();
    const hit = document.elementFromPoint(box.x + box.width / 2, box.y + box.height / 2);
    if (!target.contains(hit)) throw new Error("Delivery button does not receive pointer input");
    target.click();
    await until(
      () => item()?.textContent.includes("Awaiting confirmation"),
      "pending parcel after local commit",
    );
    const filter = root.querySelector('input[type="search"]');
    filter.value = parcel;
    filter.dispatchEvent(new Event("input"));
    await until(
      () =>
        root
          .querySelector('[data-testid="route-preview"]')
          .textContent.includes("0 to deliver · 1 pending"),
      "offline Rust preview of the saved delivery",
    );
    const [saved] = (await queue.page()).items;
    screen.close();
    await report("done", {
      id: saved.id,
      intent: saved.intentId,
      certainty: saved.certainty,
      ua: navigator.userAgent,
      viewport: window.innerWidth,
      touchPoints: navigator.maxTouchPoints,
    });
    return;
  }
  const saved = await get();
  if (!saved) throw new Error("Missing durable action on reopen");
  if (phase === "send") {
    if (saved.certainty !== "never-sent") throw new Error("Action had already been claimed");
    await queue.resume();
    const row = await until(async () => {
      const current = await get();
      return (
        (scenario === "reassigned"
          ? current.status === "rejected"
          : current.certainty === "unknown" && current.status === "retry") && current
      );
    }, "Flower's first submission");
    queue.pause();
    if (scenario === "reassigned") {
      const root = document.querySelector("main");
      const screen = mountDeliveryScreen(root, options);
      await until(
        () => root.textContent.includes("Rejected · parcel reassigned"),
        "visible refusal",
      );
      screen.close();
    }
    await report("done", {
      status: row.status,
      certainty: row.certainty,
      reason: row.reason,
      key: row.requestId,
    });
    return;
  }
  if (phase === "recover") {
    if (saved.certainty !== "unknown") throw new Error("Recovery did not start from uncertainty");
    await report("ready");
    await fetch(`/matrix/go?run=${run}`, { cache: "no-store" });
    await queue.resume();
    const row = await until(async () => {
      const latest = await get();
      return ["confirmed", "verify"].includes(latest.status) && latest;
    }, "shared durable decision");
    queue.pause();
    await report("done", {
      status: row.status,
      certainty: row.certainty,
      reason: row.reason,
      key: row.requestId,
      duplicate: row.metadata?.duplicate,
    });
    return;
  }
  if (phase !== "inspect") throw new Error("Unknown lifecycle phase");
  await queue.resume();
  queue.pause();
  const row = await get();
  await report("done", {
    status: row.status,
    certainty: row.certainty,
    reason: row.reason,
    key: row.requestId,
  });
}
main().catch((error) => report("error", { message: String(error.message) }));
