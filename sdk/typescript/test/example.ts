// ANCHOR: browser_client
import { createClient, type OfflineScope } from "@ipsomachina/flower-browser";
import type { Mutations, Queries } from "./goblin-pizza.js";

export function kitchen(endpoint: string, userToken: () => string) {
  return createClient<Queries, Mutations>({
    endpoint,
    db: "sdk",
    module: "pizza",
    credentials: () => ({ bearer: userToken() }),
  });
}

// ANCHOR_END: browser_client

export async function tipKitchen(app: ReturnType<typeof kitchen>) {
  const shop: [string, string] = ["garden", "store-0"];
  const before = await app.query("pizza.shop", shop);
  if (!before.ok) throw new Error(before.error.message);
  const intent = app.prepareMutation("pizza.tip", { shop, amount: 3 });
  const reply = await intent.send();
  if (!reply.ok && reply.error.execution === "unknown") {
    return {
      state: "pending" as const,
      idempotencyKey: intent.idempotencyKey,
      retry: () => intent.send(),
    };
  }
  if (!reply.ok) throw new Error(reply.error.message);
  return { state: "confirmed" as const, previousTips: before.value.tips, tips: reply.value };
}

export function watchKitchen(app: ReturnType<typeof kitchen>, displayTips: (tips: number) => void) {
  const sub = app.watch("pizza.shop", ["garden", "store-0"], {
    onSnapshot({ value }) {
      displayTips(value.tips);
    },
    onError(error, reconnecting) {
      console.error(error.message, { reconnecting });
    },
  });
  return () => sub.cancel();
}

// ANCHOR: offline_shop
export function watchShop(
  app: ReturnType<typeof kitchen>,
  scope: OfflineScope,
  shop: [string, string],
  panel: HTMLElement,
  storageNotice: HTMLElement,
) {
  return app.watchOffline("pizza.shop", shop, {
    scope,
    version: "shop-v1",
    onState(state) {
      if (state.kind === "empty") {
        panel.textContent = "No shop available.";
        return;
      }
      const { name, tips } = state.snapshot.value;
      const label = `${name} · ${tips} tips`;
      panel.textContent =
        state.kind === "cached"
          ? `${label} · Last confirmed ${new Date(state.confirmedAt).toLocaleString()}`
          : label;
    },
    onStorageError() {
      storageNotice.textContent = "This view may be unavailable on your next visit.";
    },
  });
}
// ANCHOR_END: offline_shop

// ANCHOR: leave_account
export async function leaveAccount(app: ReturnType<typeof kitchen>, scope: OfflineScope) {
  app.invalidateIdentity();
  await app.invalidateOfflineScope(scope);
}
// ANCHOR_END: leave_account
