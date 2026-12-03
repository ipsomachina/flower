import { hasUnpairedSurrogate } from "./protocol.js";

/** JSON carried by the module's authorization hook and call arguments. */
export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };

// These binary64 values have an integer identity that JSON.stringify can
// change when its shortest decimal spelling is read under an integer schema.
function integerToken(value: number): string | undefined {
  if (Object.is(value, -0)) return "-0";
  if (Number.isInteger(value) && !Number.isSafeInteger(value)) return BigInt(value).toString();
  return undefined;
}

/** Sort wire objects without rounding explicit raw JSON numbers in identity or view keys. */
export function parseSortedJson(text: string): Json {
  return JSON.parse(text, (_key: string, value: Json, context?: { source?: string }) => {
    if (
      typeof value === "number" &&
      context?.source &&
      context.source !== (integerToken(value) ?? String(value))
    ) {
      // Keep the application's explicit token when reserializing the decoded
      // Number would produce a different wire value.
      const raw = (JSON as JSON & { rawJSON?: (source: string) => Json }).rawJSON;
      if (!raw) throw new TypeError("Cannot preserve the original JSON number");
      return raw(context.source);
    }
    if (value === null || typeof value !== "object" || Array.isArray(value)) return value;
    const entries = Object.entries(value);
    entries.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
    return Object.fromEntries(entries);
  });
}

// Plain records can come from another window or customize Symbol.toStringTag.
// Ordinary data classes and explicit toJSON methods can also supply wire values.
function isJsonRecord(value: object): boolean {
  // JSON.stringify inserts a raw scalar without visiting its decoded value.
  const isRaw = (JSON as JSON & { isRawJSON?: (v: unknown) => v is { rawJSON: string } }).isRawJSON;
  if (isRaw?.(value)) {
    const scalar: unknown = JSON.parse(value.rawJSON);
    return (
      !(typeof scalar === "string" && hasUnpairedSurrogate(scalar)) &&
      !(typeof scalar === "number" && !Number.isFinite(scalar))
    );
  }
  const prototype = Object.getPrototypeOf(value);
  return (
    prototype === null ||
    Object.getPrototypeOf(prototype) === null ||
    Object.prototype.toString.call(value) === "[object Object]"
  );
}

// Reject inputs that JSON.stringify would silently replace or drop.
// Optional members can be omitted. An explicit JSON null travels unchanged.
export function serialize(value: unknown): string {
  const rawJSON = (JSON as JSON & { rawJSON?: (text: string) => unknown }).rawJSON;
  let markedInteger = false;
  const wire = JSON.stringify(value, (key, member: unknown) => {
    if (
      hasUnpairedSurrogate(key) ||
      (typeof member === "string" && hasUnpairedSurrogate(member)) ||
      member === undefined ||
      typeof member === "function" ||
      typeof member === "symbol" ||
      (typeof member === "number" && !Number.isFinite(member)) ||
      (member !== null &&
        typeof member === "object" &&
        !Array.isArray(member) &&
        !isJsonRecord(member))
    ) {
      throw new TypeError(`Expected a JSON value at ${key || "the root"}`);
    }
    if (typeof member === "number") {
      const token = integerToken(member);
      if (token !== undefined) {
        if (rawJSON) return rawJSON(token);
        // Validated application strings and keys cannot contain a lone surrogate.
        markedInteger = true;
        return "\ud800" + token;
      }
    }
    return member;
  });
  return markedInteger ? wire.replace(/"\\ud800(-?\d+)"/g, "$1") : wire;
}

/** Take one transport credential snapshot in the same JSON context for every call. */
export function snapshotCredentials(value: Json | undefined): Json | undefined {
  if (value === undefined || (typeof value === "string" && !hasUnpairedSurrogate(value)))
    return value;
  return parseSortedJson(serialize(value));
}

/** Preserve the actual JSON member context for toJSON("args") and retain raw number tokens. */
export function freezeArgs(args: unknown): string {
  return serialize({ args }).slice('{"args":'.length, -1);
}

/** Opaque storage validator. Store the exact string returned by the query. */
export type EntityVersion = string;

export interface Versioned<T> {
  value: T;
  version: EntityVersion;
}

export function checkedEntityVersion(value: EntityVersion | undefined): EntityVersion | undefined {
  if (
    value !== undefined &&
    (typeof value !== "string" ||
      !value ||
      value.length > 256 ||
      hasUnpairedSurrogate(value) ||
      new TextEncoder().encode(value).length > 256)
  ) {
    throw new TypeError("Expected an entity version of 1 to 256 UTF-8 bytes");
  }
  return value;
}

/** Prepared and queued commands must have one unambiguous transport contract. */
export function checkPreparedGuards(revision: string | null, version: EntityVersion | undefined) {
  if (revision !== null && version !== undefined) {
    throw Object.assign(new TypeError("Database and entity preconditions cannot be combined"), {
      code: "incompatible_preconditions",
    });
  }
}

export function encodeExpectedRevision(value: bigint | undefined): string | null {
  if (value === undefined) return null;
  if (typeof value !== "bigint" || value < 0n || value > 0xffffffffffffffffn) {
    throw new TypeError("Expected a u64 revision");
  }
  return value.toString();
}

/** Insert only previously validated JSON tokens. Credentials are captured afresh by the caller. */
export function frozenMutationBody(
  db: string,
  module: string,
  name: string,
  argsWire: string,
  key: string,
  expectedRevision: string | null,
  credentials: Json | undefined,
  expectedEntityVersion?: EntityVersion,
): string {
  const fields = serialize({
    db,
    module,
    name,
    idempotency_key: key,
    ...(expectedEntityVersion !== undefined && { expected_entity_version: expectedEntityVersion }),
    ...(credentials !== undefined && { credentials }),
  });
  const revision = expectedRevision === null ? "" : `,"expected_revision":${expectedRevision}`;
  return `${fields.slice(0, -1)},"args":${argsWire}${revision}}`;
}
