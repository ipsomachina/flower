import type { Json } from "./json.js";
import { counter, MAX_WATCH_VALUE_DEPTH, parseWireObject } from "./protocol.js";
import type { WatchSnapshot } from "./watch.js";

const MAX_OPERATIONS = 256;
const MAX_PATH_BYTES = 16 * 1024;
const MAX_TOTAL_PATH_BYTES = 64 * 1024;
const utf8 = new TextEncoder();

// A wire number may use exponent notation and expand to at most 25 bytes
// in JS decimal notation. A UTF-16 code unit needs at most three UTF-8 bytes.
// Charge the entire envelope to cheaply overestimate any increase in JSON size.
export function patchSizeBound(wire: string): number {
  return 32 * wire.length;
}

function quotedBytes(text: string): number {
  let bytes = 2;
  for (let start = 0; start < text.length; ) {
    let end = Math.min(start + 4096, text.length);
    // Keep a surrogate pair in the same chunk to preserve its UTF-8 encoding.
    if (end < text.length && (text.charCodeAt(end) & 0xfc00) === 0xdc00) end--;
    bytes += utf8.encode(JSON.stringify(text.slice(start, end))).length - 2;
    start = end;
  }
  return bytes;
}

// Recount only when accumulated wire charges reach the limit. Use bounded
// string chunks and the existing tree instead of rendering another full view.
export function materializedBytes(value: Json, depth = 0): number {
  if (depth > MAX_WATCH_VALUE_DEPTH)
    throw new TypeError("Watch result exceeds Flower's value depth");
  if (typeof value === "string") return quotedBytes(value);
  if (value === null || typeof value !== "object") {
    return Object.is(value, -0) ? 2 : String(value).length;
  }
  let bytes = 2;
  let comma = 0;
  if (Array.isArray(value)) {
    for (const member of value) {
      bytes += comma + materializedBytes(member, depth + 1);
      comma = 1;
    }
  } else {
    for (const key in value) {
      if (!Object.hasOwn(value, key)) continue;
      bytes += comma + quotedBytes(key) + 1 + materializedBytes(value[key] as Json, depth + 1);
      comma = 1;
    }
  }
  return bytes;
}

// A replacement can join a valid path and a valid subtree at excessive depth.
// Inspect only the inserted JSON. Existing branches keep their depth.
function validateDepth(value: Json, depth: number) {
  if (depth > MAX_WATCH_VALUE_DEPTH)
    throw new TypeError("Watch result exceeds Flower's value depth");
  if (value !== null && typeof value === "object") {
    for (const key in value) {
      if (Object.hasOwn(value, key))
        validateDepth((value as Record<string, Json>)[key] as Json, depth + 1);
    }
  }
}

function arrayIndex(segment: string, length: number, insert: boolean): number {
  if (insert && segment === "-") return length;
  if (!/^(0|[1-9][0-9]*)$/.test(segment)) throw new TypeError("Invalid patch array index");
  const index = Number(segment);
  if (insert ? index > length : index >= length) throw new TypeError("Patch index out of bounds");
  return index;
}

// The server renders object keys in UTF-8 byte order. JavaScript enumerates its
// integer keys first, then other strings in insertion order. After an addition,
// reproduce the order a caller would get by parsing the next full snapshot.
function compareKeys(a: string, b: string): number {
  for (let i = 0; i < Math.min(a.length, b.length); ) {
    const x = a.codePointAt(i) as number;
    const y = b.codePointAt(i) as number;
    if (x !== y) return x - y;
    i += x > 0xffff ? 2 : 1;
  }
  return a.length - b.length;
}

function setMember(object: Record<string, Json>, key: string, value: Json) {
  // JSON.parse creates ordinary own data properties, including "__proto__".
  Object.defineProperty(object, key, {
    value,
    writable: true,
    enumerable: true,
    configurable: true,
  });
}

/** Mutate the connection's private JSON tree. On failure the caller discards
 * the entire connection. No part of this tree belongs to an observer. */
export function applyWatchPatch<T>(
  text: string,
  previous: WatchSnapshot<T> | undefined,
): WatchSnapshot<T> {
  const frame = parseWireObject(text, "patch");
  const base = counter(frame, "base");
  const id = counter(frame, "id");
  const revision = counter(frame, "revision");
  if (previous?.id !== base || base === id) throw new TypeError("Watch patch has no matching base");
  if (revision < previous.revision) throw new TypeError("Watch patch revision moved backwards");
  if (!Array.isArray(frame.patch) || frame.patch.length > MAX_OPERATIONS) {
    throw new TypeError("Invalid watch patch operation list");
  }

  let value = previous.value as Json;
  let pathBytes = 0;
  let added: Set<Record<string, Json>> | undefined;
  for (const operation of frame.patch) {
    if (!operation || typeof operation !== "object" || Array.isArray(operation)) {
      throw new TypeError("Expected a patch operation");
    }
    if (!Object.hasOwn(operation, "op") || !Object.hasOwn(operation, "path")) {
      throw new TypeError("Watch patch operation needs an op and a path");
    }
    const { op, path } = operation;
    if (op !== "add" && op !== "remove" && op !== "replace") {
      throw new TypeError("Unsupported watch patch operation");
    }
    if (op !== "remove" && !Object.hasOwn(operation, "value")) {
      throw new TypeError("Watch patch operation has no value");
    }
    if (typeof path !== "string" || path.length > MAX_PATH_BYTES || /~(?![01])/.test(path)) {
      throw new TypeError("Invalid JSON Pointer");
    }
    if (path === "") {
      if (op === "remove") throw new TypeError("Cannot remove the entire watch result");
      validateDepth(operation.value, 0);
      value = operation.value;
      continue;
    }
    const bytes = utf8.encode(path).length;
    pathBytes += bytes;
    if (!path.startsWith("/") || bytes > MAX_PATH_BYTES || pathBytes > MAX_TOTAL_PATH_BYTES) {
      throw new TypeError("Invalid watch patch path");
    }

    const segments = path.slice(1).split("/");
    if (segments.length > MAX_WATCH_VALUE_DEPTH)
      throw new TypeError("Watch path exceeds Flower's value depth");
    if (op !== "remove") validateDepth(operation.value, segments.length);
    let parent = value;
    for (const [i, token] of segments.entries()) {
      if (parent === null || typeof parent !== "object")
        throw new TypeError("Invalid patch parent");
      const key = token.replaceAll("~1", "/").replaceAll("~0", "~");
      const last = i === segments.length - 1;
      if (Array.isArray(parent)) {
        const index = arrayIndex(key, parent.length, last && op === "add");
        if (!last) parent = parent[index] as Json;
        else if (op === "add") parent.splice(index, 0, operation.value);
        else if (op === "remove") parent.splice(index, 1);
        else parent[index] = operation.value;
      } else {
        const exists = Object.hasOwn(parent, key);
        if (!exists && !(last && op === "add")) throw new TypeError("Patch member is missing");
        if (!last) parent = parent[key] as Json;
        else if (op === "remove") delete parent[key];
        else {
          if (!exists) {
            added ??= new Set();
            added.add(parent);
          }
          setMember(parent, key, operation.value);
        }
      }
    }
  }
  for (const object of added ?? []) {
    for (const key of Object.keys(object).sort(compareKeys)) {
      const member = object[key] as Json;
      delete object[key];
      setMember(object, key, member);
    }
  }
  return { ...previous, id, revision, value: value as T, reset: false };
}
