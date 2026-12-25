// The build pins the HTML, CSS, SDK and browser Wasm model to one cache version.
const name = "flower-routes-shell-" + __DIGEST__;
const assets = __ASSETS__;
self.addEventListener("install", event => {
  // The browser's HTTP cache may still hold files from the previous build.
  const requests = assets.map(path => new Request(path, { cache: "reload" }));
  event.waitUntil(caches.open(name).then(cache => cache.addAll(requests)).then(() => self.skipWaiting()));
});
self.addEventListener("activate", event => {
  event.waitUntil((async () => {
    for (const key of await caches.keys()) {
      if (key.startsWith("flower-routes-shell-") && key !== name) await caches.delete(key);
    }
    await self.clients.claim();
  })());
});
self.addEventListener("fetch", event => {
  const request = event.request;
  const url = new URL(request.url);
  if (request.method !== "GET" || url.origin !== self.location.origin ||
      url.search || !assets.includes(url.pathname)) return;
  event.respondWith(caches.open(name).then(async cache => (await cache.match(request)) ?? fetch(request)));
});
