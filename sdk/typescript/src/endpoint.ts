/** The directory URL used for both transport and offline deployment identity. */
export function normalizeEndpoint(value: string | URL): URL {
  const endpoint = new URL(value);
  if (
    !["http:", "https:"].includes(endpoint.protocol) ||
    endpoint.username ||
    endpoint.password ||
    endpoint.search ||
    endpoint.hash
  ) {
    throw new TypeError("Expected an HTTP(S) endpoint without user info, query or fragment");
  }
  if (!endpoint.pathname.endsWith("/")) endpoint.pathname += "/";
  // URL.search and URL.hash omit empty delimiters such as a trailing '?'.
  // Relative network requests and cache addresses both use the directory itself.
  endpoint.search = "";
  endpoint.hash = "";
  return endpoint;
}
