/** Model code is loaded without a login. Leave freshness to HTTP and the
 * application's service worker, even when two screens use the same URL. */
export async function fetchModel(source: URL | string, signal?: AbortSignal): Promise<ArrayBuffer> {
  const response = await fetch(source, {
    mode: "same-origin",
    credentials: "omit",
    redirect: "error",
    ...(signal && { signal }),
  });
  if (!response.ok) {
    // A stalled error page must not keep the connection open through retries.
    void response.body?.cancel().catch(() => {});
    throw new Error(`Offline model request failed (${response.status})`);
  }
  return response.arrayBuffer();
}

type Reader = (bytes: ArrayBuffer | undefined) => void;
const pending = new Map<string, { controller: AbortController; readers: Set<Reader> }>();

// A window and its SharedWorker have separate agent clusters, so compiled
// WebAssembly.Modules cannot cross this port. Share the in-flight bytes.
export function subscribeModel(url: string, reader: Reader) {
  let download = pending.get(url);
  if (!download) {
    const controller = new AbortController();
    const readers = new Set<Reader>();
    download = { controller, readers };
    pending.set(url, download);
    function finish(bytes?: ArrayBuffer) {
      if (controller.signal.aborted) return;
      pending.delete(url);
      for (const receive of readers) receive(bytes);
      readers.clear();
    }
    void fetchModel(url, controller.signal).then(finish, () => finish());
  }
  const { controller, readers } = download;
  readers.add(reader);
  return () => {
    if (readers.delete(reader) && !readers.size) {
      pending.delete(url);
      controller.abort();
    }
  };
}
