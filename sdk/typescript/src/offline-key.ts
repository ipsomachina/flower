import { type Json, parseSortedJson, serialize } from "./json.js";

/** Stable, opaque local identifiers supplied by the signed-in application. */
export interface OfflineScope {
  readonly account: string;
  readonly organization?: string;
}

function nonempty(value: string, label: string): string {
  if (typeof value !== "string" || value.length === 0) {
    throw new TypeError(`Offline views require a nonempty ${label}`);
  }
  return value;
}

/** Recognize the original address that could have come from any mount at this origin. */
export function isLegacyOriginScope(scope: string): boolean {
  try {
    const parts: unknown = JSON.parse(scope);
    if (!Array.isArray(parts) || parts.length !== 5 || typeof parts[0] !== "string") return false;
    const url = new URL(parts[0]);
    return (url.protocol === "https:" || url.protocol === "http:") && parts[0] === url.origin;
  } catch {
    return false;
  }
}

export function scopeKey(base: URL, db: string, module: string, scope: OfflineScope): string {
  // base is the same normalized directory used to resolve v1/watch. Keep the
  // existing mount addresses (one directory separator omitted on disk). Give
  // root an explicit address distinct from both legacy origins and the // mount.
  const deployment = base.pathname === "/" ? [base.href] : base.href.slice(0, -1);
  const { account, organization } = scope;
  return JSON.stringify([
    deployment,
    db,
    module,
    nonempty(account, "account ID"),
    organization === undefined ? null : nonempty(organization, "organization ID"),
  ]);
}

function hasNumber(value: Json): boolean {
  if (typeof value === "number") return true;
  if (value === null || typeof value !== "object") return false;
  // parseSortedJson retains only noncanonical numeric tokens as raw JSON values.
  if ((JSON as JSON & { isRawJSON?: (value: unknown) => boolean }).isRawJSON?.(value)) return true;
  return Object.values(value).some(hasNumber);
}

/** v1/v2 rounded raw JSON arguments before choosing a storage address. */
export function isLegacyNumericView(key: string): boolean {
  if (!key.startsWith("[")) return false;
  try {
    const parts: unknown = JSON.parse(key);
    return (
      Array.isArray(parts) &&
      parts.length === 3 &&
      typeof parts[0] === "string" &&
      typeof parts[1] === "string" &&
      hasNumber(parts[2])
    );
  } catch {
    return false;
  }
}

export function viewKey(version: string, name: string, payload: string): string {
  nonempty(version, "view version");
  // Work from the wire encoding. A getter or toJSON on the caller's arguments
  // must never run a second time and select a different view from the request.
  const { args } = parseSortedJson(payload) as { args: Json };
  const key = serialize([version, name, args]);
  return hasNumber(args) ? `numeric:${key}` : key;
}
