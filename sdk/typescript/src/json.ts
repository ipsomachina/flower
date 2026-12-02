import { hasUnpairedSurrogate } from "./protocol.js";

/** JSON carried by the module's authorization hook and call arguments. */
export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };

/** Sort wire objects without rounding explicit raw JSON numbers in identity or view keys. */
export function parseSortedJson(text: string): Json {
  return JSON.parse(text, (_key: string, value: Json, context?: { source?: string }) => {
    if (Object.is(value, -0) && context?.source === "-0") return value;
    if (typeof value === "number" && context?.source && context.source !== String(value)) {
      // The input was produced by JSON.stringify. A different numeric token
      // can only come from a raw JSON value supplied by the application.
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
  let markedNegativeZero = false;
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
    if (Object.is(member, -0)) {
      if (rawJSON) return rawJSON("-0");
      // A lone surrogate cannot occur in a validated key or string value.
      // Use its quoted JSON token as a placeholder on older Fetch runtimes.
      markedNegativeZero = true;
      return "\ud800";
    }
    return member;
  });
  return markedNegativeZero ? wire.replaceAll('"\\ud800"', "-0") : wire;
}
