import { type EntityVersion, frozenMutationBody, type Json, snapshotCredentials } from "./json.js";
import {
  type CallMetadata,
  counter,
  decimalCounter,
  decodeCall,
  hasUnpairedSurrogate,
  parseWireObject,
  retryableStatus,
  unsupportedProtocol,
} from "./protocol.js";

export interface RetryIdentity {
  incarnation: string;
  epoch: string;
  minEpoch: string;
  epochMs: string | null;
  initialized: boolean;
}

function record(value: unknown): value is Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === null || proto === Object.prototype;
}

function decimal(value: unknown): value is string {
  try {
    decimalCounter(value);
    return true;
  } catch {
    return false;
  }
}

function hex(value: unknown, length: number): value is string {
  return typeof value === "string" && value.length === length && !/[^0-9a-f]/.test(value);
}

export function isRetryIdentity(value: unknown): value is RetryIdentity {
  return (
    record(value) &&
    hex(value.incarnation, 16) &&
    typeof value.initialized === "boolean" &&
    decimal(value.epoch) &&
    decimal(value.minEpoch) &&
    BigInt(value.minEpoch) <= BigInt(value.epoch) &&
    (value.epochMs === null || decimal(value.epochMs))
  );
}

export function usableIdentity(value: RetryIdentity): boolean {
  return isRetryIdentity(value) && value.initialized && value.incarnation !== "0000000000000000";
}

export function retryIdentityRegressed(
  known: RetryIdentity | undefined,
  offered: RetryIdentity,
): boolean {
  return (
    known?.incarnation === offered.incarnation &&
    (BigInt(offered.epoch) < BigInt(known.epoch) ||
      BigInt(offered.minEpoch) < BigInt(known.minEpoch))
  );
}

export function decodeRetryIdentity(raw: string): RetryIdentity {
  const body = parseWireObject(raw);
  const identity = {
    incarnation: body.incarnation,
    initialized: body.initialized,
    epoch: String(counter(body, "epoch")),
    minEpoch: String(counter(body, "min_epoch")),
    epochMs: body.epoch_ms === null ? null : String(counter(body, "epoch_ms")),
  };
  if (!isRetryIdentity(identity)) throw new TypeError("Invalid Flower retry identity");
  return identity;
}

/** Equivalent to Rust RetryIdentity::request_id for the same UTF-8 intent bytes. */
export async function intentDigest(text: string): Promise<string> {
  if (hasUnpairedSurrogate(text)) throw new TypeError("Invalid Unicode in intent");
  const bytes = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
  return Array.from(new Uint8Array(bytes), (n) => n.toString(16).padStart(2, "0")).join("");
}

export function scopedKey(identity: RetryIdentity, digest: string): string {
  if (!usableIdentity(identity) || !hex(digest, 64)) throw new TypeError("Invalid scoped identity");
  return `f1:${identity.incarnation}:${identity.epoch}:${digest}`;
}

export function isScopedKey(value: unknown): value is string {
  if (typeof value !== "string" || value.length > 105) return false;
  const [prefix, incarnation, epoch, digest, ...tail] = value.split(":");
  return (
    prefix === "f1" &&
    hex(incarnation, 16) &&
    incarnation !== "0000000000000000" &&
    decimal(epoch) &&
    hex(digest, 64) &&
    tail.length === 0
  );
}

export function actionBody(
  db: string,
  module: string,
  name: string,
  argsWire: string,
  key: string,
  expectedRevision: string | null,
  credentials: Json | undefined,
  expectedEntityVersion?: EntityVersion,
): string {
  if (!isScopedKey(key)) throw new TypeError("Invalid offline action key");
  if (expectedRevision !== null) decimalCounter(expectedRevision);
  // A stored token must be exactly one JSON value before interpolation in the
  // envelope. Do not stringify the parse result: JS can round valid wire numbers.
  JSON.parse(argsWire);
  // Flower treats a JSON null as absent, including when produced by toJSON.
  const snapshot = snapshotCredentials(credentials);
  if (snapshot == null) throw new TypeError("Offline actions require credentials");
  return frozenMutationBody(
    db,
    module,
    name,
    argsWire,
    key,
    expectedRevision,
    snapshot,
    expectedEntityVersion,
  );
}

export interface ActionRefusal {
  code: string;
  message: string;
  details?: Json;
}

export interface ActionDecision {
  state: "confirmed" | "rejected" | "retry" | "auth" | "verify" | "blocked";
  /** A previous attempt may have produced an effect for which we have no proof. */
  uncertain: boolean;
  reason: string;
  retryAfterMs?: bigint;
  metadata?: CallMetadata;
  value?: Json;
  refusal?: ActionRefusal;
}

function unsigned(value: unknown): value is bigint {
  return typeof value === "bigint" && value >= 0n && value <= 18446744073709551615n;
}

function scalar(value: unknown): value is string {
  return typeof value === "string" && !hasUnpairedSurrogate(value);
}

function hasReceipt(meta: CallMetadata) {
  // Node::done_response gives admission refusals position zero. Only an
  // explicitly replayed, pre-stamping receipt can prove a decision there.
  return (
    unsigned(meta.revision) &&
    unsigned(meta.position) &&
    (meta.position > 0n || meta.duplicate === true)
  );
}

export function isActionMetadata(value: unknown): value is CallMetadata {
  if (
    !record(value) ||
    !Object.keys(value).every((key) =>
      [
        "revision",
        "position",
        "revisions",
        "positions",
        "duplicate",
        "receiptRecorded",
        "readToken",
      ].includes(key),
    )
  )
    return false;
  for (const key of ["revision", "position"]) {
    if (key in value && value[key] !== null && !unsigned(value[key])) return false;
  }
  for (const key of ["revisions", "positions"]) {
    const counters = value[key];
    if (
      key in value &&
      counters !== null &&
      !(
        record(counters) &&
        Object.entries(counters).every(([name, count]) => scalar(name) && unsigned(count))
      )
    )
      return false;
  }
  if ("duplicate" in value && typeof value.duplicate !== "boolean") return false;
  if ("receiptRecorded" in value && value.receiptRecorded !== true) return false;
  const token = value.readToken;
  if (!("readToken" in value) || token === null) return true;
  return (
    record(token) &&
    Object.keys(token).every((key) =>
      ["version", "database", "group", "incarnation", "revision", "position"].includes(key),
    ) &&
    token.version === 1 &&
    scalar(token.database) &&
    token.database.length > 0 &&
    scalar(token.group) &&
    token.group.length > 0 &&
    decimal(token.incarnation) &&
    token.incarnation !== "0" &&
    decimal(token.revision) &&
    token.revision === String(value.revision) &&
    decimal(token.position) &&
    (token.position === String(value.position) ||
      (value.duplicate === true && token.position === "0"))
  );
}

// Stored wire values come from JSON. IndexedDB can also hold cycles, typed
// arrays, NaN and other values which cannot be values of a Flower method.
function json(value: unknown): value is Json {
  const pending = [value];
  const seen = new WeakSet<object>();
  while (pending.length) {
    const member = pending.pop();
    if (member === null || typeof member === "boolean") continue;
    if (typeof member === "string" && !hasUnpairedSurrogate(member)) continue;
    if (typeof member === "number" && Number.isFinite(member)) continue;
    if (!Array.isArray(member) && !record(member)) return false;
    if (seen.has(member)) return false;
    seen.add(member);
    const entries = Object.entries(member);
    if (
      Array.isArray(member) &&
      (member.length !== entries.length || entries.some(([key], i) => key !== String(i)))
    )
      return false;
    for (const [k, v] of entries) {
      if (!scalar(k)) return false;
      pending.push(v);
    }
  }
  return true;
}

function isActionRefusal(value: unknown): value is ActionRefusal {
  return (
    record(value) &&
    typeof value.code === "string" &&
    typeof value.message === "string" &&
    json(value)
  );
}

export function isActionDecision(value: unknown): value is ActionDecision {
  if (
    !record(value) ||
    !scalar(value.reason) ||
    typeof value.uncertain !== "boolean" ||
    ("retryAfterMs" in value && !unsigned(value.retryAfterMs))
  )
    return false;
  if (value.state === "confirmed" || value.state === "rejected") {
    const meta = value.metadata;
    return (
      value.uncertain === false &&
      ((isActionMetadata(meta) &&
        (hasReceipt(meta) ||
          (value.state === "rejected" &&
            value.reason === "stale_entity" &&
            meta.receiptRecorded === true &&
            Object.keys(meta).every((key) => key === "receiptRecorded" || key === "duplicate") &&
            record(value.refusal) &&
            value.refusal.details === undefined))) ||
        (value.reason === "business_evidence" && !("metadata" in value))) &&
      (value.state === "confirmed"
        ? json(value.value) && !("refusal" in value) && !(record(meta) && meta.receiptRecorded)
        : isActionRefusal(value.refusal) &&
          !("value" in value) &&
          (!meta ||
            (value.reason === value.refusal.code &&
              ((record(meta) && (meta.duplicate === true || meta.receiptRecorded === true)) ||
                !unrecorded(value.refusal.code)))))
    );
  }
  if ("value" in value || "refusal" in value || "metadata" in value) return false;
  switch (value.state) {
    case "verify":
      return value.uncertain;
    case "blocked":
      return !value.uncertain;
    case "retry":
    case "auth":
      return true;
    default:
      return false;
  }
}

function receipt(from: CallMetadata): CallMetadata {
  const { revision, position, duplicate, revisions, positions, readToken } = from;
  return {
    ...(revision !== undefined && { revision }),
    ...(position !== undefined && { position }),
    ...(duplicate !== undefined && { duplicate }),
    ...(revisions !== undefined && { revisions }),
    ...(positions !== undefined && { positions }),
    ...(readToken !== undefined && { readToken }),
  };
}

// Once fetch starts, a transport failure cannot rule out a server commit.
export function networkFailure(): ActionDecision {
  return { state: "retry", uncertain: true, reason: "network_failure" };
}

// An HTTP 422 alone does not prove that Flower recorded one of these outcomes.
const unsafeReceipt = new Set([
  "wrong_history",
  "epoch_not_admitted",
  "epoch_retired",
  "identity_conflict",
  "receipt_released",
  "already_acknowledged",
  "retry_session_closed",
  "retry_session_forbidden",
  "retry_session_unknown",
  "retry_session_mismatch",
  "outcome_unavailable",
  "stale_revision",
  "partition_retired",
  "transaction_too_large",
]);

// A replicated entry can fail admission without recording a receipt.
// Retry these failures with the original request ID.
const transientAdmission = new Set([
  "receipt_budget_exceeded",
  "queue_purging",
  "transaction_prepared",
  "stale_batch",
  "partition_moving",
  "partition_moved",
  "retention_not_initialized",
]);

function unrecorded(code: string) {
  return unsafeReceipt.has(code) || transientAdmission.has(code);
}

export function classifyReply(
  raw: string,
  response: Pick<Response, "headers" | "status">,
  db: string,
  previouslyUncertain: boolean,
  entityGuarded = false,
): ActionDecision {
  const result = decodeCall<Json, ActionRefusal>(raw, response, true, entityGuarded);
  const metadata = result.ok ? result : result.error;
  const wait =
    !result.ok && result.error.retryAfterMs != null
      ? { retryAfterMs: result.error.retryAfterMs }
      : {};
  const wrongDb = metadata.readToken && metadata.readToken.database !== db;
  function invalidReply(): ActionDecision {
    // A broken body leaves execution unknown. Replay a lost success or a
    // temporary gateway failure, but respect a refusal or incompatible peer.
    const retry =
      !unsupportedProtocol(response) &&
      (response.status === 200 || retryableStatus(response.status));
    return {
      state: retry ? "retry" : "verify",
      uncertain: true,
      reason: "invalid_response",
      ...wait,
    };
  }
  if (wrongDb) return invalidReply();
  if (result.ok) {
    if (!hasReceipt(result)) return invalidReply();
    return {
      state: "confirmed",
      uncertain: false,
      reason: "server_receipt",
      value: result.value,
      metadata: receipt(result),
    };
  }
  const error = result.error;
  // A 401 from an incompatible peer cannot establish that renewing the
  // login makes redelivery safe. Preserve the protocol refusal and its wait.
  if (error.kind === "invalid-response" && unsupportedProtocol(response)) return invalidReply();
  if (error.kind === "authorization" || response.status === 401 || response.status === 403) {
    // An auth gateway can use a non-JSON body. In that case the status gives
    // actionable access advice but cannot establish nonexecution.
    const uncertain = previouslyUncertain || error.execution !== "not_started";
    // A 401 can be cleared by a new login. Keep the same key and any
    // uncertainty while waiting. A 403 can mean access was revoked.
    const state = uncertain && response.status !== 401 ? "verify" : "auth";
    return { state, uncertain, reason: "access_denied", ...wait };
  }
  if (error.kind === "entity-conflict") {
    if (previouslyUncertain && !error.duplicate)
      return { state: "verify", uncertain: true, reason: "outcome_unavailable" };
    if (!error.receiptRecorded)
      return { state: "blocked", uncertain: false, reason: "stale_entity" };
    return {
      state: "rejected",
      uncertain: false,
      reason: "stale_entity",
      metadata: {
        receiptRecorded: true,
        ...(error.duplicate !== undefined && { duplicate: error.duplicate }),
      },
      refusal: { code: "stale_entity", message: error.message },
    };
  }
  if (
    entityGuarded &&
    previouslyUncertain &&
    !error.duplicate &&
    error.kind === "business" &&
    (error.receiptRecorded || !unrecorded(error.code))
  )
    return { state: "verify", uncertain: true, reason: "outcome_unavailable" };
  const failureEnvelope = response.status === 422 || response.status === 200;
  // A matching receipt proves a guest refusal even when its code also names
  // an admission error. Some nodes choose the HTTP status from that code.
  const replay =
    error.duplicate === true &&
    error.kind === "business" &&
    (failureEnvelope || (response.status === 413 && error.code === "transaction_too_large"));
  if (
    error.code !== undefined &&
    (error.receiptRecorded ||
      (!entityGuarded &&
        (replay ||
          (failureEnvelope &&
            error.kind === "business" &&
            error.execution === "decided" &&
            !unrecorded(error.code))))) &&
    hasReceipt(error)
  ) {
    return {
      state: "rejected",
      uncertain: false,
      reason: error.code,
      ...wait,
      // Keep ordinary and replayed records readable to older live queue instances.
      metadata: {
        ...receipt(error),
        ...(error.receiptRecorded &&
          !error.duplicate &&
          unrecorded(error.code) && { receiptRecorded: true }),
      },
      refusal: {
        code: error.code,
        message: error.message,
        ...("details" in error && { details: error.details as Json }),
      },
    };
  }
  if (error.code && unsafeReceipt.has(error.code)) {
    const uncertain = previouslyUncertain || error.code === "outcome_unavailable";
    return { state: uncertain ? "verify" : "blocked", uncertain, reason: error.code, ...wait };
  }
  if (error.code && transientAdmission.has(error.code)) {
    return { state: "retry", uncertain: previouslyUncertain, reason: error.code, ...wait };
  }
  // A hook can fail before receipt lookup. Flower then returns HTTP 422
  // without either counter. decodeCall rejects partial receipt metadata.
  if (
    error.kind === "business" &&
    error.execution === "decided" &&
    (entityGuarded ||
      error.position === 0n ||
      (response.status === 422 && error.position === undefined))
  ) {
    if (error.code === "ACCESS_DENIED" || error.code === "unauthorized")
      return {
        state: previouslyUncertain ? "verify" : "auth",
        uncertain: previouslyUncertain,
        reason: "access_denied",
        ...wait,
      };
    return {
      state: previouslyUncertain ? "verify" : "blocked",
      uncertain: previouslyUncertain,
      reason: "admission_refused",
      ...wait,
    };
  }
  const uncertain = previouslyUncertain || error.execution !== "not_started";
  if (error.kind === "invalid-response") return invalidReply();
  // Keep protocol diagnostics free of arbitrary body texts, policy headers
  // and transport exceptions. Only a correlated business refusal exposes data.
  if (error.retryable) return { state: "retry", uncertain, reason: "server_retry", ...wait };
  return { state: uncertain ? "verify" : "blocked", uncertain, reason: "server_refused", ...wait };
}
