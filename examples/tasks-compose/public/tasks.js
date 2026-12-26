import settings from "./settings.js";

const connection = document.querySelector("#connection");
const list = document.querySelector("ul");
const empty = document.querySelector("#empty");
const error = document.querySelector("#error");
const form = document.querySelector("form");
const title = document.querySelector("#title");

function call(path, name, args, extra = {}) {
  return fetch("/v1/" + path, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ db: "demo", module: "tasks", name, args, ...extra }),
  });
}

async function mutate(name, args, key = crypto.randomUUID()) {
  error.textContent = "";
  const reply = await call("mutate", name, args, { idempotency_key: key });
  if (!reply.ok) {
    const problem = await reply.json().catch(() => ({}));
    throw new Error(problem.message || `Request failed (HTTP ${reply.status})`);
  }
}

let pendingAdd;
form.addEventListener("submit", async event => {
  event.preventDefault();
  const text = title.value.trim();
  if (!text || form.querySelector("button").disabled) return;
  const button = form.querySelector("button");
  button.disabled = true;
  // The write can commit before the browser loses the response.
  if (pendingAdd?.args.title !== text) {
    pendingAdd = { args: { id: crypto.randomUUID(), title: text }, key: crypto.randomUUID() };
  }
  try {
    await mutate("add_task", pendingAdd.args, pendingAdd.key);
    pendingAdd = undefined;
    if (title.value.trim() === text) title.value = "";
  } catch (reason) {
    error.textContent = reason.message;
  } finally {
    button.disabled = false;
  }
});

function show(tasks) {
  empty.hidden = tasks.length !== 0;
  list.replaceChildren(...tasks.map(task => {
    const row = document.createElement("li");
    const label = document.createElement("label");
    const box = document.createElement("input");
    box.type = "checkbox";
    box.addEventListener("change", async () => {
      box.disabled = true;
      try {
        await mutate("complete_task", { id: task.id });
      } catch (reason) {
        box.checked = false;
        box.disabled = false;
        error.textContent = reason.message;
      }
    });
    label.append(box, task.title);
    row.append(label);
    return row;
  }));
}

// With deltas disabled Flower sends complete snapshots. A new subscription
// starts with the current list, including any changes missed offline.
async function watch() {
  let delay = settings.retryDelayMs;
  for (;;) {
    try {
      const reply = await call("watch", "open_tasks", { page_size: settings.pageSize });
      if (!reply.ok) throw new Error(`Watch failed (HTTP ${reply.status})`);
      const reader = reply.body.pipeThrough(new TextDecoderStream()).getReader();
      let pending = "";
      try {
        for (;;) {
          const { value, done } = await reader.read();
          if (done) break;
          pending += value;
          let boundary;
          while ((boundary = /\r?\n\r?\n/.exec(pending))) {
            const lines = pending.slice(0, boundary.index).split(/\r?\n/);
            pending = pending.slice(boundary.index + boundary[0].length);
            const event = lines.find(line => line.startsWith("event:"))?.slice(6).trim();
            if (event === "error") throw new Error("Subscription ended");
            if (event !== "snapshot" && event !== "reset") continue;
            const data = lines.filter(line => line.startsWith("data:")).map(line => line.slice(5)).join("\n");
            show(JSON.parse(data).value);
            connection.textContent = "Live";
            delay = settings.retryDelayMs;
          }
        }
      } finally {
        await reader.cancel().catch(() => {});
        reader.releaseLock();
      }
    } catch {
      // The loop also handles the proxy and server restarting independently.
    }
    connection.textContent = "Reconnecting…";
    await new Promise(resolve => setTimeout(resolve, delay));
    delay = Math.min(delay * 2, Math.max(settings.retryDelayMs, settings.maxRetryDelayMs));
  }
}

watch();
