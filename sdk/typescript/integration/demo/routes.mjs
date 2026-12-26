import assert from "node:assert/strict";
import { chromium } from "playwright-core";

// Use the demo's server, UI, SDK and service worker.
// The dispatcher remains online while the driver's entire browser goes offline.
export async function testRoutes(url, browser, profileDir) {
  const preview = (page, remaining, pending) =>
    page
      .getByTestId("route-preview")
      .filter({ hasText: `À livrer : ${remaining} · En attente : ${pending}` })
      .waitFor();
  const launch = () =>
    chromium.launchPersistentContext(profileDir, {
      executablePath: process.env.CHROME_BIN,
    });
  let context = await launch();
  const dispatch = await browser.newPage();
  try {
    const driver = await context.newPage();
    await driver.goto(`${url}/routes.html`);
    await driver.getByLabel("Profil de démonstration").selectOption("Alice");
    await driver.getByText("Tournée confirmée par Flower", { exact: true }).waitFor();
    await driver.getByText("Disponible hors ligne sur cet appareil.", { exact: true }).waitFor();
    await preview(driver, 1, 0);
    const alice = driver.getByRole("button", { name: "Marquer livré" });
    await alice.waitFor();
    await context.setOffline(true);
    await alice.click();
    await driver
      .getByText("COLIS-001 · Geste enregistré sur cet appareil.", { exact: true })
      .waitFor();
    await preview(driver, 0, 1);
    await context.close();
    context = await launch();
    await context.setOffline(true);
    const resumed = await context.newPage();
    await resumed.goto(`${url}/routes.html#Alice`);
    // A SharedWorker's requests are not attributed to the page. Check the
    // shell directly and exercise the cached code through the preview below.
    const assets = await resumed.evaluate(async () => {
      const model = await caches.match("/sdk/route-model.wasm");
      const worker = await caches.match("/sdk/shared-worker.js");
      return { type: model?.headers.get("content-type"), worker: worker?.ok };
    });
    assert.deepEqual(assets, { type: "application/wasm", worker: true });
    await resumed.getByText(/Dernière tournée enregistrée/).waitFor();
    const journal = resumed.locator("#route ul").nth(1);
    await journal.getByText(/COLIS-001 · En attente de confirmation/).waitFor();
    await preview(resumed, 0, 1);
    // Neither prefix has been queried before. Only the saved route and journal are available.
    const filter = resumed.getByRole("searchbox", { name: "Filtrer les colis" });
    await filter.fill("OLIS");
    await preview(resumed, 0, 0);
    await filter.fill("COLIS-0");
    await preview(resumed, 0, 1);
    await filter.clear();

    await dispatch.goto(`${url}/dispatch.html`);
    await dispatch.getByLabel("Livreur").selectOption("Karim");
    await dispatch.getByRole("button", { name: "Affecter" }).click();
    await dispatch.getByText("Colis affecté à Karim.", { exact: true }).waitFor();
    await context.setOffline(false);
    await journal.getByText(/COLIS-001 · Refusé · colis réaffecté/).waitFor();
    await preview(resumed, 0, 0);
    await resumed.getByLabel("Profil de démonstration").selectOption("Karim");
    await preview(resumed, 1, 0);
    const receipt = resumed.waitForResponse(
      (reply) =>
        reply.url() === `${url}/v1/mutate` &&
        reply.request().postDataJSON().name === "mark_delivered",
    );
    await resumed.getByRole("button", { name: "Marquer livré" }).click();
    assert.equal((await (await receipt).json()).value.driver, "Karim");
    await journal.getByText(/COLIS-001 · Livraison confirmée/).waitFor();
    await preview(resumed, 0, 0);
    assert.equal(await journal.getByText(/Refusé/).count(), 0);
    await resumed.locator("#route ul").first().getByRole("listitem").waitFor({ state: "detached" });
    const remainingRoutes = await resumed.evaluate(async () => {
      const read = async (credentials) => {
        const reply = await fetch("/v1/query", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            db: "demo",
            module: "routes",
            name: "my_route",
            args: {},
            credentials,
          }),
        });
        return reply.json();
      };
      return Promise.all(["demo-driver:Alice", "demo-driver:Karim"].map(read));
    });
    assert.ok(remainingRoutes.every((result) => result.ok && result.value.length === 0));
    await resumed.getByLabel("Profil de démonstration").selectOption("Alice");
    await journal.getByText(/COLIS-001 · Refusé · colis réaffecté/).waitFor();
    assert.equal(await journal.getByText(/Livraison confirmée/).count(), 0);
    for (const address of [
      "/admin",
      "/v1/admin/retention",
      "/v1/retry?db=private",
      "/tasks.wasm",
      "/routes.wasm",
      "/sdk/sdk_test_routes.wasm",
      "/demo-sessions/dispatcher",
      "/.flower-demo/server/.demo-token",
      "/.flower-demo/sessions/dispatcher",
    ]) {
      assert.equal((await fetch(url + address)).status, 404, address);
    }
  } finally {
    await dispatch.close();
    await context.close();
  }
}
