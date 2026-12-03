/** A failed request's certainty and its retry advice describe different things. */
export type Execution = "not_started" | "decided" | "unknown";
export type Origin = "application" | "authorization" | "admission" | "host" | "protocol";

export interface ReadToken {
  version: 1;
  database: string;
  group: string;
  incarnation: string;
  revision: string;
  position: string;
}

export interface CallMetadata {
  revision?: bigint | null;
  position?: bigint | null;
  duplicate?: boolean;
  /** Flower proved this refusal by storing or replaying its own outcome. */
  receiptRecorded?: true;
  revisions?: Record<string, bigint> | null;
  positions?: Record<string, bigint> | null;
  readToken?: ReadToken | null;
}

type HttpResponse = Pick<Response, "status" | "headers">;
type DeclaredCode<E> = E extends { code: infer Code extends string } ? Code : string;

interface FailureInfo extends CallMetadata {
  message: string;
  execution: Execution;
  retryable: boolean;
  code?: string;
  details?: unknown;
  status?: number;
  headers?: Headers;
  origin?: Origin;
  /** Effective wait including any Retry-After floor. */
  retryAfterMs?: bigint | null;
  /** Native advice when the HTTP header asks for a longer wait. */
  reportedRetryAfterMs?: bigint | null;
  /** Native certainty when a receipt refusal leaves the original delivery unresolved. */
  reportedExecution?: Execution;
  leader?: bigint | null;
}

export type CallError<E> =
  | (FailureInfo & {
      kind: "business";
      code: string;
      /** Match a module's declared codes before using its generated error shape. */
      declared(...codes: DeclaredCode<E>[]): E | undefined;
    })
  | (FailureInfo & { kind: "unconfirmed"; code: "outcome_unavailable" })
  | (FailureInfo & { kind: "entity-conflict"; code: "stale_entity" })
  | (FailureInfo & { kind: "authorization" | "server"; code: string })
  | (FailureInfo & { kind: "transport"; cause: unknown })
  | (FailureInfo & { kind: "invalid-response" });

export type CallResult<T, E> =
  | ({ ok: true; value: T } & CallMetadata & HttpResponse)
  | { ok: false; error: CallError<E> };

export type WriteResult<T, E> = CallResult<T, E> &
  ({ ok: false } | { revision: bigint; position: bigint });

type WireObject = Record<string, unknown>;

export const MAX_WATCH_VALUE_DEPTH = 128; // flower_sdk::value::MAX_VALUE_DEPTH.

// Retain the original token only for decoded metadata that needs it.
const numberSources = new WeakMap<object, Map<string, string>>();

function object(value: unknown): WireObject {
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new TypeError("Expected a JSON object");
  }
  return value as WireObject;
}

// JSON.parse has checked the grammar. Find the end of one quoted string, skipping
// escaped quotes without interpreting or allocating its contents.
function stringEnd(text: string, start: number): number {
  let quote = text.indexOf('"', start + 1);
  while (quote !== -1) {
    let slash = quote;
    while (text[slash - 1] === "\\") slash--;
    if ((quote - slash) % 2 === 0) return quote + 1;
    quote = text.indexOf('"', quote + 1);
  }
  throw new TypeError("Unterminated JSON string");
}

// Inspect only direct fields of a protocol object. A nested application value
// stays under the normal JSON decoder, including its number and object semantics.
function captureFields(
  text: string,
  body: WireObject | undefined,
  start: number,
  root = true,
  frame?: "snapshot" | "patch",
): number {
  const boundary = /["[\]{},]/g;
  const nested = /["[\]{}]/g;
  const seen = new Set<string>();
  let cursor = start + 1;
  let depth = 0;
  let key: string | undefined;
  let valueStart = cursor;
  while (cursor < text.length) {
    const pattern = depth === 0 ? boundary : nested;
    pattern.lastIndex = cursor;
    const token = pattern.exec(text);
    if (!token) break;
    cursor = pattern.lastIndex;
    const mark = token[0];
    if (mark === '"') {
      cursor = stringEnd(text, token.index);
      if (depth === 0 && key === undefined) {
        key = JSON.parse(text.slice(token.index, cursor)) as string;
        if (seen.has(key)) throw new TypeError(`Duplicate protocol field ${key}`);
        seen.add(key);
        valueStart = text.indexOf(":", cursor) + 1;
        while (text.charCodeAt(valueStart) <= 32) valueStart++;
      }
    } else if (mark === "{" || mark === "[") {
      // A container at the maximum depth may be empty; its children
      // would exceed Flower's value depth. Check within the existing scan.
      if (frame === "snapshot" && key === "value" && depth === MAX_WATCH_VALUE_DEPTH) {
        let next = cursor;
        while (text.charCodeAt(next) <= 32) next++;
        if (text[next] !== (mark === "[" ? "]" : "}")) {
          throw new TypeError("Watch result exceeds Flower's value depth");
        }
      }
      // Each operation must have unambiguous fields (RFC 6902, Appendix A.13).
      if (frame === "patch" && key === "patch" && depth === 1 && mark === "{") {
        cursor = captureFields(text, undefined, token.index, false);
        continue;
      }
      depth++;
    } else if (depth > 0) {
      depth--;
    } else {
      if (key !== undefined) {
        const value = body?.[key];
        if (body && typeof value === "number" && Number.isInteger(value)) {
          const raw = text.slice(valueStart, token.index).trimEnd();
          if (!Number.isSafeInteger(value) || raw !== String(value)) {
            let sources = numberSources.get(body);
            if (!sources) {
              sources = new Map();
              numberSources.set(body, sources);
            }
            sources.set(key, raw);
          }
        } else if (
          root &&
          (frame === "snapshot"
            ? key === "history"
            : !frame &&
              ["read_token", "problem", "revisions", "positions", "history"].includes(key)) &&
          text[valueStart] === "{"
        ) {
          captureFields(text, object(value), valueStart, false);
        }
        key = undefined;
      }
      if (mark === "}") return cursor;
    }
  }
  throw new TypeError("Unterminated protocol object");
}

// Unicode-mode character classes match scalar pairs as one code point.
export function hasUnpairedSurrogate(text: string): boolean {
  return /[\uD800-\uDFFF]/u.test(text);
}

export function parseWireObject(text: string, frame?: "snapshot" | "patch"): WireObject {
  const body = object(
    JSON.parse(text, (key, value: unknown) => {
      if (hasUnpairedSurrogate(key) || (typeof value === "string" && hasUnpairedSurrogate(value))) {
        throw new TypeError("Flower strings must contain Unicode scalar values");
      }
      if (typeof value === "number" && !Number.isFinite(value)) {
        throw new TypeError("JSON number exceeds the finite Flower number range");
      }
      return value;
    }),
  );
  captureFields(text, body, text.indexOf("{"), true, frame);
  return body;
}

const maxU64 = "18446744073709551615";

export function decimalCounter(value: unknown): string {
  if (
    typeof value !== "string" ||
    value.length === 0 ||
    value.length > maxU64.length ||
    /[^0-9]/.test(value) ||
    (value.length > 1 && value[0] === "0") ||
    (value.length === maxU64.length && value > maxU64)
  ) {
    throw new TypeError("Expected a canonical u64 decimal");
  }
  return value;
}

export function watchHistory(value: unknown): { group: string; incarnation: string } | null {
  if (value === null) return null;
  const h = object(value);
  if (
    !Object.hasOwn(h, "group") ||
    typeof h.group !== "string" ||
    !h.group ||
    !Object.hasOwn(h, "incarnation")
  ) {
    throw new TypeError("Watch history requires a group and an incarnation");
  }
  const incarnation = decimalCounter(h.incarnation);
  if (incarnation === "0") throw new TypeError("Watch history has zero incarnation");
  return { group: h.group, incarnation };
}

export function counter(body: WireObject, key: string): bigint {
  const value = body[key];
  if (!Object.hasOwn(body, key) || typeof value !== "number")
    throw new TypeError(`Expected numeric ${key}`);
  const raw = numberSources.get(body)?.get(key);
  if (raw !== undefined) return BigInt(decimalCounter(raw));
  if (!Number.isSafeInteger(value) || value < 0 || Object.is(value, -0)) {
    throw new TypeError(`Cannot represent ${key} as an exact unsigned integer`);
  }
  return BigInt(value);
}

function readToken(value: unknown): ReadToken {
  const token = object(value);
  const { database, group, incarnation } = token;
  if (
    counter(token, "version") !== 1n ||
    typeof database !== "string" ||
    !database ||
    typeof group !== "string" ||
    !group ||
    incarnation === "0"
  ) {
    throw new TypeError("Invalid or unsupported read token");
  }
  return {
    version: 1,
    database,
    group,
    incarnation: decimalCounter(incarnation),
    revision: decimalCounter(token.revision),
    position: decimalCounter(token.position),
  };
}

export function encodeReadBound(value: ReadToken, database: string) {
  const token = readToken(value);
  if (token.database !== database)
    throw new TypeError("Read token belongs to a different database");
  if (token.database.length + token.group.length > 6144)
    throw new TypeError("Read token too large");
  if (hasUnpairedSurrogate(token.database) || hasUnpairedSurrogate(token.group)) {
    throw new TypeError("Invalid Unicode in read token");
  }
  const bytes = new TextEncoder().encode(JSON.stringify(token));
  // Flower accepts up to 8192 unpadded base64url characters.
  if (bytes.length > 6144) throw new TypeError("Read token too large");
  const header = btoa(String.fromCharCode(...bytes))
    .replace(/=/g, "")
    .replace(/\+/g, "-")
    .replace(/\//g, "_");
  return {
    header,
    group: token.group,
    revision: BigInt(token.revision),
    position: BigInt(token.position),
  };
}

function headerToken(encoded: string): ReadToken {
  if (!encoded || encoded.length > 8192 || /[^A-Za-z0-9_-]/.test(encoded)) {
    throw new TypeError("Invalid encoded read token");
  }
  const base64 = encoded.replace(/-/g, "+").replace(/_/g, "/");
  const decoded = atob(base64);
  // atob accepts nonzero unused bits; Flower's URL_SAFE_NO_PAD decoder rejects them.
  if (btoa(decoded).replace(/=+$/, "") !== base64) throw new TypeError("Noncanonical read token");
  const bytes = Uint8Array.from(decoded, (c) => c.charCodeAt(0));
  return readToken(parseWireObject(new TextDecoder("utf-8", { fatal: true }).decode(bytes)));
}

function ordering(body: WireObject, response: HttpResponse): CallMetadata {
  const result: CallMetadata = {};
  for (const key of ["revision", "position"] as const) {
    if (key in body) result[key] = body[key] === null ? null : counter(body, key);
  }
  for (const key of ["revisions", "positions"] as const) {
    if (!(key in body)) continue;
    if (body[key] === null) {
      result[key] = null;
    } else {
      const counters = object(body[key]);
      result[key] = Object.fromEntries(
        Object.keys(counters).map((name) => [name, counter(counters, name)]),
      );
    }
  }
  if ("duplicate" in body) {
    if (typeof body.duplicate !== "boolean") throw new TypeError("Invalid duplicate flag");
    result.duplicate = body.duplicate;
  }
  if ("read_token" in body)
    result.readToken = body.read_token === null ? null : readToken(body.read_token);
  const encoded = response.headers.get("x-flower-read-token");
  if (encoded !== null) {
    const header = headerToken(encoded);
    const bodyToken = result.readToken;
    if (
      bodyToken &&
      (Object.keys(header) as (keyof ReadToken)[]).some((key) => header[key] !== bodyToken[key])
    ) {
      throw new TypeError("Contradictory read tokens in response header and body");
    }
    result.readToken = header;
  }
  return result;
}

function checkReceiptToken(meta: CallMetadata) {
  const token = meta.readToken;
  if (!token) return;
  // post_mutate preserves the receipt revision. On a replay it can omit a
  // positional fence (zero) because the receipt might predate a group move.
  if (
    meta.revision?.toString() !== token.revision ||
    (meta.position?.toString() !== token.position &&
      !(meta.duplicate === true && token.position === "0"))
  ) {
    throw new TypeError("Read token disagrees with mutation receipt");
  }
}

function oneOf<T extends string>(value: unknown, choices: readonly T[]): value is T {
  return choices.some((choice) => choice === value);
}

export function httpInfo(
  response?: HttpResponse,
): Pick<FailureInfo, "status" | "headers" | "retryAfterMs"> {
  if (!response) return {};
  const { status, headers } = response;
  const text = headers.get("retry-after");
  if (!text) return { status, headers };
  if (/^[0-9]+$/.test(text)) {
    const digits = text.replace(/^0+/, "") || "0";
    // Match the native transport's saturating millisecond conversion.
    const limit = BigInt(maxU64);
    const ms = digits.length > maxU64.length ? limit : BigInt(digits) * 1000n;
    return { status, headers, retryAfterMs: ms > limit ? limit : ms };
  }
  // HTTP dates in gateway responses can use GMT explicitly or the older asctime form.
  if (
    (/^[A-Za-z]+, /.test(text) && text.endsWith(" GMT")) ||
    /^[A-Z][a-z]{2} [A-Z][a-z]{2} [ 0-9][0-9] [0-9]{2}:[0-9]{2}:[0-9]{2} [0-9]{4}$/.test(text)
  ) {
    const time = Date.parse(text.endsWith(" GMT") ? text : `${text} GMT`);
    if (Number.isFinite(time))
      return { status, headers, retryAfterMs: BigInt(Math.max(0, time - Date.now())) };
  }
  return { status, headers };
}

function nativeProblem(problem: WireObject, response: HttpResponse) {
  const { code, message, origin, execution, retryable } = problem;
  const status = Number(counter(problem, "status"));
  if (
    status < 100 ||
    status > 999 ||
    status !== response.status ||
    typeof code !== "string" ||
    typeof message !== "string" ||
    !oneOf(origin, ["application", "authorization", "admission", "host", "protocol"] as const) ||
    !oneOf(execution, ["not_started", "decided", "unknown"] as const) ||
    typeof retryable !== "boolean"
  ) {
    throw new TypeError("Invalid Flower problem");
  }
  return { code, message, origin, execution, retryable };
}

// These receipt refusals cannot decide whether a previous delivery applied
// (flower_protocol::unresolved_outcome).
const unresolvedReceipt = new Set([
  "wrong_history",
  "epoch_retired",
  "receipt_released",
  "already_acknowledged",
  "retry_session_closed",
  "retry_session_unknown",
  "retry_session_mismatch",
  "outcome_unavailable",
]);

function legacyProblem(code: string, message: string, status: number, recorded: boolean) {
  let origin: Origin = "host";
  let execution: Execution = "unknown";
  let retryable = [429, 502, 503, 504].includes(status) && code !== "unavailable";
  if (status === 401 || status === 403) {
    origin = "authorization";
    execution = "not_started";
  } else if (status === 422 || status === 200) {
    origin = "application";
    execution = "decided";
  } else if ([400, 404, 413, 415].includes(status)) {
    origin = "protocol";
    execution = "not_started";
  }
  if (code === "overloaded" && !recorded) {
    origin = "admission";
    execution = "not_started";
  }
  if (code === "queue_purging" && !recorded) {
    origin = "host";
    execution = "not_started";
    retryable = true;
  }
  return { code, message, origin, execution, retryable };
}

export function decodeFailure<E>(
  body: WireObject,
  response: HttpResponse,
  write = false,
  entityGuarded = false,
): CallError<E> {
  const { code } = body;
  // ApiError::Forward sends {ok:false, code:"forward", leader} without a message.
  const forward = response.status === 503 && code === "forward";
  const message =
    forward && !("message" in body) ? "Request must be forwarded to the leader" : body.message;
  if (typeof code !== "string" || typeof message !== "string") {
    throw new TypeError("Failed call has no code or message");
  }
  if (
    "receipt_recorded" in body &&
    (typeof body.receipt_recorded !== "boolean" || (body.receipt_recorded && !write))
  )
    throw new TypeError("Invalid recorded receipt marker");
  const recorded = write && body.receipt_recorded === true;
  const problem = "problem" in body ? object(body.problem) : undefined;
  const parsed = problem
    ? nativeProblem(problem, response)
    : legacyProblem(code, message, response.status, recorded);
  if (problem && (parsed.code !== code || ("message" in body && parsed.message !== message))) {
    throw new TypeError("Contradictory failure code or message in Flower problem");
  }
  const info: FailureInfo & { code: string } = {
    ...parsed,
    ...httpInfo(response),
    ...ordering(body, response),
  };
  if (entityGuarded && info.duplicate === true && !recorded)
    throw new TypeError("Guarded replay has no recorded refusal");
  // Older peers reported certain guest codes as admission faults even when
  // replaying an existing receipt. Only those specific mappings are compatible.
  if (
    write &&
    !recorded &&
    problem &&
    info.duplicate === true &&
    [200, 413, 422].includes(response.status) &&
    parsed.origin !== "authorization"
  ) {
    const oldMapping =
      parsed.execution === "not_started" &&
      ((response.status === 413 &&
        code === "transaction_too_large" &&
        parsed.origin === "protocol") ||
        (response.status !== 413 && code === "queue_purging" && parsed.origin === "host") ||
        (response.status !== 413 && code === "overloaded" && parsed.origin === "admission"));
    if (!oldMapping && (parsed.origin !== "application" || parsed.execution !== "decided"))
      throw new TypeError("Contradictory duplicate refusal");
  }
  if (entityGuarded && code === "stale_entity") {
    if (
      response.status !== 422 ||
      parsed.origin !== "application" ||
      parsed.execution !== "decided" ||
      info.revision != null ||
      info.position != null ||
      info.readToken != null ||
      info.revisions != null ||
      info.positions != null ||
      Object.keys(body).some(
        (key) =>
          !["ok", "code", "message", "duplicate", "receipt_recorded", "problem"].includes(key),
      ) ||
      parsed.retryable ||
      (problem &&
        Object.keys(problem).some(
          (key) => !["status", "code", "message", "origin", "execution", "retryable"].includes(key),
        )) ||
      (info.duplicate === true && !recorded)
    )
      throw new TypeError("Invalid entity conflict");
    return { ...info, kind: "entity-conflict", code, ...(recorded && { receiptRecorded: true }) };
  }
  if (recorded) {
    if (
      (response.status !== 422 && response.status !== 200) ||
      parsed.origin !== "application" ||
      parsed.execution !== "decided" ||
      info.revision == null ||
      info.position == null ||
      (info.position === 0n && info.duplicate !== true)
    )
      throw new TypeError("Inconsistent recorded refusal");
    info.receiptRecorded = true;
  } else if (write && unresolvedReceipt.has(parsed.code) && parsed.execution !== "unknown") {
    if (problem) info.reportedExecution = parsed.execution;
    info.execution = "unknown";
  }
  if (forward && "leader" in body)
    info.leader = body.leader === null ? null : counter(body, "leader");
  if (problem && "details" in problem) info.details = problem.details;
  else if ("details" in body) info.details = body.details;
  const advice = problem && "retry_after_ms" in problem ? problem : body;
  if ("retry_after_ms" in advice) {
    const reported = advice.retry_after_ms === null ? null : counter(advice, "retry_after_ms");
    if (info.retryAfterMs != null && (reported === null || info.retryAfterMs > reported)) {
      info.reportedRetryAfterMs = reported;
    } else {
      info.retryAfterMs = reported;
    }
  }

  if (parsed.origin === "authorization" || response.status === 401 || response.status === 403) {
    return { ...info, kind: "authorization" };
  }
  if (parsed.origin === "application") {
    const failure = {
      code: parsed.code,
      message: parsed.message,
      ...("details" in info ? { details: info.details } : {}),
    };
    return {
      ...info,
      kind: "business",
      declared: (...codes) =>
        codes.some((code) => code === failure.code) ? (failure as E) : undefined,
    };
  }
  return { ...info, kind: "server" };
}

export function identityChanged(execution: "not_started" | "unknown"): CallError<never> {
  return {
    kind: "authorization",
    code: "client_identity_changed",
    message: "This request belongs to a previous credential context",
    execution,
    retryable: false,
  };
}

export function transportError(
  cause: unknown,
  execution: Execution = "unknown",
  response?: HttpResponse,
): CallError<never> {
  // Fetch rejection and AbortSignal.reason can be any JavaScript value,
  // including an object without a string representation.
  let message: string;
  try {
    message = cause instanceof Error ? String(cause.message) : String(cause);
  } catch {
    message = "Transport interrupted";
  }
  return {
    kind: "transport",
    cause,
    message,
    execution,
    retryable: true,
    ...httpInfo(response),
  };
}

export function invalidResponse(message: string, response?: HttpResponse): CallError<never> {
  return {
    kind: "invalid-response",
    message,
    execution: "unknown",
    retryable: false,
    ...httpInfo(response),
  };
}

export function decodeCall<T, E>(
  text: string,
  response: HttpResponse,
  write: true,
  entityGuarded?: boolean,
): WriteResult<T, E>;
export function decodeCall<T, E>(
  text: string,
  response: HttpResponse,
  write: boolean,
  entityGuarded?: boolean,
): CallResult<T, E>;
export function decodeCall<T, E>(
  text: string,
  response: HttpResponse,
  write: boolean,
  entityGuarded = false,
): CallResult<T, E> {
  try {
    const version = response.headers.get("x-flower-protocol-version");
    if (version !== null && version !== "1")
      throw new TypeError(`Unsupported protocol version ${version}`);
    if (response.status >= 200 && response.status < 300 && response.status !== 200) {
      throw new TypeError(`Unexpected HTTP ${response.status} for a Flower call outcome`);
    }
    // The group dispatcher can refuse a body before the v1 header is added.
    // Other non-JSON responses cannot establish whether a mutation was executed.
    const plainRefusal =
      (response.status === 413 && text === "request body too large") ||
      (response.status === 400 && text === "request body failed");
    if (
      plainRefusal &&
      response.headers.get("content-type")?.split(";")[0]?.trim() === "text/plain"
    ) {
      return {
        ok: false,
        error: {
          kind: "server",
          code: `status ${response.status}`,
          message: text,
          origin: "protocol",
          execution: "not_started",
          retryable: false,
          ...httpInfo(response),
        },
      };
    }
    const body = parseWireObject(text);
    if (body.ok === false) {
      const error = decodeFailure<E>(body, response, write, entityGuarded);
      // A refused HTTP request can precede the write. Recorded outcomes include both counters.
      if (
        write &&
        error.kind !== "entity-conflict" &&
        (response.status === 200 ||
          "revision" in body ||
          "position" in body ||
          "duplicate" in body) &&
        (error.revision == null || error.position == null)
      ) {
        throw new TypeError("Mutation outcome has no revision or position");
      }
      if (write && error.revision != null && error.position != null) checkReceiptToken(error);
      return { ok: false, error };
    }
    if ("receipt_recorded" in body && body.receipt_recorded !== false)
      throw new TypeError("Successful response carries a recorded refusal");
    for (const key of ["code", "message"]) {
      if (key in body && body[key] !== null && typeof body[key] !== "string") {
        throw new TypeError(`Invalid ${key} in call outcome`);
      }
    }
    if (body.ok !== true || !("value" in body) || response.status !== 200) {
      throw new TypeError("Invalid call outcome or HTTP status");
    }
    const meta = ordering(body, response);
    if (write && (meta.revision == null || meta.position == null)) {
      throw new TypeError("Mutation outcome has no revision or position");
    }
    if (entityGuarded && meta.position === 0n && !meta.duplicate)
      throw new TypeError("Guarded success has no receipt position");
    if (write) checkReceiptToken(meta);
    return {
      ok: true,
      value: body.value as T,
      status: response.status,
      headers: response.headers,
      ...meta,
    };
  } catch (cause) {
    return {
      ok: false,
      error: invalidResponse(cause instanceof Error ? cause.message : String(cause), response),
    };
  }
}
