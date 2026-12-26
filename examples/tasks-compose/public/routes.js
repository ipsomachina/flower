import { mountDeliveryScreen } from "./sdk/mark-delivered.js";
import settings from "./settings.js";

const profile = document.querySelector("#profile");
const root = document.querySelector("#route");
const notice = document.querySelector("#notice");
let current;
let switching = false;

function open(name) {
  if (!["Alice", "Karim"].includes(name)) return;
  const controller = new AbortController();
  // Anyone using the loopback example may select either demonstration identity.
  const session = { account: name, credentials: "demo-driver:" + name };
  const screen = mountDeliveryScreen(root, {
    ...settings,
    sharedWorker: true,
    endpoint: location.origin, db: "demo", module: "routes",
    session: () => session, signal: controller.signal,
  });
  current = { name, screen, controller };
}

profile.value = ["#Alice", "#Karim"].includes(location.hash) ? location.hash.slice(1) : "";
open(profile.value);
profile.addEventListener("change", async () => {
  if (switching) return;
  switching = true;
  profile.disabled = true;
  const name = profile.value;
  try {
    if (current) {
      await current.screen.logout();
      current.controller.abort();
      current = undefined;
    }
    history.replaceState(null, "", "/routes.html" + (name ? "#" + name : ""));
    open(name);
  } catch {
    profile.value = current?.name ?? "";
    notice.textContent = "Le changement de profil a échoué. Réessayez.";
  } finally {
    profile.disabled = false;
    switching = false;
  }
});

async function prepareOffline() {
  await navigator.serviceWorker.register("/sw.js");
  await navigator.serviceWorker.ready;
  const controlled = () => { notice.textContent = "Disponible hors ligne sur cet appareil."; };
  if (navigator.serviceWorker.controller) controlled();
  else navigator.serviceWorker.addEventListener("controllerchange", controlled, { once: true });
}
prepareOffline().catch(() => { notice.textContent = "Ouverture hors ligne indisponible."; });
