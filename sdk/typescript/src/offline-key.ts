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

export function scopeKey(base: URL, db: string, module: string, scope: OfflineScope): string {
  const { account, organization } = scope;
  return JSON.stringify([
    base.href,
    db,
    module,
    nonempty(account, "account ID"),
    organization === undefined ? null : nonempty(organization, "organization ID"),
  ]);
}

export function viewKey(version: string, name: string, payload: string): string {
  nonempty(version, "view version");
  // Work from the wire encoding. A getter or toJSON on the caller's arguments
  // must never run a second time and select a different view from the request.
  const { args } = parseSortedJson(payload) as { args: Json };
  return serialize([version, name, args]);
}
