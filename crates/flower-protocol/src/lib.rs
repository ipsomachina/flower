//! Runtime-independent wire contracts shared by clients and servers.
//! Additive fields are allowed; versions and required fields are validated.
pub mod json;
pub mod request;

pub use flower_sdk::{EntityVersion, Versioned};
const _: () = assert!(APPLY & ENTITY != 0);
/// Older servers have no handler at this path. Never fall back to ordinary mutation.
pub const ENTITY_MUTATION_PATH: &str = "/v1/mutate-entity";

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const VERSION: u32 = 1;
/// Framing of the group's sync snapshot, independent of the database payloads.
pub const SYNC_SNAPSHOT_VERSION: u32 = 1;

// These are compile-time properties of the implementation, never capabilities
// received from a peer. Assign a bit only to a change in replicated semantics.
// A subset cannot replay the full set, or vice versa, even on an empty device.
const RANKS: u8 = 1;
const ENTITY: u8 = 2;
const PROJECTIONS: u8 = 4;
const fn apply_features() -> u8 {
    let mut bits = 0;
    let mut i = 0;
    while i < CAPABILITIES.len() {
        bits |= match CAPABILITIES[i].as_bytes() {
            b"sql_pagination" => RANKS,
            b"entity_preconditions" => ENTITY,
            b"projection_v1" => PROJECTIONS,
            _ => 0,
        };
        i += 1;
    }
    bits
}
const APPLY: u8 = apply_features();
/// Reserve a fresh generation for incompatible changes to any of these formats.
pub const STATE_MACHINE_VERSION: u32 = 0x5a00 | APPLY as u32;
pub const SYNC_VERSION: u32 = STATE_MACHINE_VERSION;
/// Counted indexes require a logical migration from pre-ranking backups.
pub const RANKED_PAGES: bool = APPLY & RANKS != 0;
/// Entity establishment and SQL page routing each change peer messages.
pub const RAFT_WIRE: u32 = match (RANKED_PAGES, APPLY & ENTITY != 0) {
    (false, false) => 11,
    (false, true) => 12,
    (true, false) => 13,
    (true, true) => 14,
};
/// Projections alone use ordinary records. Ranked and stamped images require
/// their own decoder, including on offline restore and partition moves.
pub const VALUE_FORMAT: u8 = if APPLY == PROJECTIONS { 4 } else { 32 | APPLY };
pub const TOKEN_HEADER: &str = "x-flower-read-token";
pub const AT_LEAST_HEADER: &str = "x-flower-at-least";
pub const CONSISTENCY_HEADER: &str = "x-flower-consistency";
pub const CAPABILITIES: &[&str] = &[
    "read_tokens",
    "scoped_commands",
    "entity_preconditions",
    "watch_history",
    "sync_since",
    "causal_read_ack",
];
pub const ACK_LIMIT: u64 = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Capability {
    /// The peer issues read tokens. Bounded queries also need `CausalReadAck`.
    ReadTokens,
    ScopedCommands,
    EntityPreconditions,
    WatchHistory,
    SyncSince,
    /// Successful queries echo the exact validated `x-flower-at-least` bound.
    CausalReadAck,
}
impl Capability {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ReadTokens => "read_tokens",
            Self::ScopedCommands => "scoped_commands",
            Self::EntityPreconditions => "entity_preconditions",
            Self::WatchHistory => "watch_history",
            Self::SyncSince => "sync_since",
            Self::CausalReadAck => "causal_read_ack",
        }
    }
    pub const ALL: &'static [Self] = &[
        Self::ReadTokens,
        Self::ScopedCommands,
        Self::EntityPreconditions,
        Self::WatchHistory,
        Self::SyncSince,
        Self::CausalReadAck,
    ];
}

/// The published version-one wire schema and cross-language golden cases.
pub const WIRE_SCHEMA: &str = include_str!("../schema/v1.schema.json");
pub const GOLDEN_FIXTURES: &str = include_str!("../fixtures/v1.json");

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Discovery {
    pub version: u32,
    pub capabilities: Vec<String>,
}

/// These refusals cannot establish the outcome of the original delivery.
pub fn unresolved_outcome(code: &str) -> bool {
    matches!(
        code,
        "wrong_history"
            | "epoch_retired"
            | "identity_conflict"
            | "receipt_released"
            | "already_acknowledged"
            | "retry_session_closed"
            | "retry_session_unknown"
            | "retry_session_mismatch"
            | "retry_session_forbidden"
            | "outcome_unavailable"
    )
}

/// One call outcome. Missing values differ from explicit JSON null.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CallEnvelope {
    pub ok: bool,
    #[serde(
        default,
        deserialize_with = "json::present_value",
        skip_serializing_if = "Option::is_none"
    )]
    pub value: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(
        default,
        deserialize_with = "json::optional_value",
        skip_serializing_if = "Option::is_none"
    )]
    pub details: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revisions: Option<std::collections::BTreeMap<String, u64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub positions: Option<std::collections::BTreeMap<String, u64>>,
    #[serde(default)]
    pub duplicate: bool,
    /// A failed mutation's own outcome was durably recorded. Absent on older peers.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub receipt_recorded: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_token: Option<ReadToken>,
}
impl CallEnvelope {
    /// Decode a response without counting the envelope against the depth
    /// of its value or refusal details. Those are the only recursive fields
    /// and both use the bounded literal JSON decoder.
    pub fn decode(bytes: &[u8]) -> serde_json::Result<Self> {
        let mut input = serde_json::Deserializer::from_slice(bytes);
        input.disable_recursion_limit();
        let call = Self::deserialize(&mut input)?;
        input.end()?;
        Ok(call)
    }

    /// The guarded endpoint redacts ordering metadata on a stale edit. A recorded
    /// refusal can still prove the decision for an authenticated scoped replay.
    pub fn validate_entity(&self) -> Result<(), String> {
        if (self.ok && self.position == Some(0) && !self.duplicate)
            || (!self.ok && self.duplicate && !self.receipt_recorded)
        {
            return Err("guarded response has no receipt proof".into());
        }
        if self.code.as_deref() == Some("stale_entity") && !self.ok {
            if self.message.is_none()
                || self.value.is_some()
                || self.details.is_some()
                || self.revision.is_some()
                || self.position.is_some()
                || self.read_token.is_some()
                || self.revisions.is_some()
                || self.positions.is_some()
            {
                return Err("invalid entity conflict envelope".into());
            }
            return Ok(());
        }
        self.validate(true)
    }

    pub fn validate(&self, write: bool) -> Result<(), String> {
        if self.ok && self.value.is_none() {
            return Err("successful call has no value".into());
        }
        if !self.ok && (self.code.is_none() || self.message.is_none()) {
            return Err("failed call has no code or message".into());
        }
        if write && (self.revision.is_none() || self.position.is_none()) {
            return Err("write outcome has no ordering metadata".into());
        }
        if self.receipt_recorded
            && (!write || self.ok || (self.position == Some(0) && !self.duplicate))
        {
            return Err("invalid recorded refusal".into());
        }
        if let Some(token) = &self.read_token {
            token.validate()?;
        }
        Ok(())
    }
}

macro_rules! counter {
    ($name:ident) => {
        #[derive(
            Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize,
        )]
        #[serde(transparent)]
        pub struct $name(#[serde(with = "decimal")] pub u64);
    };
}
counter!(Revision);
counter!(LogPosition);
counter!(Incarnation);

/// Counters carry their scope and history; positions and revisions never interchange.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadToken {
    pub version: u32,
    pub database: String,
    pub group: String,
    pub incarnation: Incarnation,
    pub revision: Revision,
    pub position: LogPosition,
}

impl ReadToken {
    const MAX_HEADER_LEN: usize = 8192;
    // Three JSON bytes fill four characters of the base64url header.
    const MAX_JSON_LEN: usize = Self::MAX_HEADER_LEN / 4 * 3;

    /// Can this token be sent as a causal bound? A valid receipt may
    /// contain a token whose serialized form is too long for the header.
    pub fn validate_header(&self) -> Result<(), String> {
        // Avoid serializing ordinary tokens on every write and watch event.
        // Field names, punctuation and full-width counters fit in 256 bytes.
        // A byte in either name takes at most six bytes after JSON escaping.
        if self.database.len() + self.group.len() <= (Self::MAX_JSON_LEN - 256) / 6 {
            self.validate()
        } else {
            self.encode().map(drop)
        }
    }

    pub fn encode(&self) -> Result<String, String> {
        use base64::Engine;
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(|e| e.to_string())?;
        if bytes.len() > Self::MAX_JSON_LEN {
            return Err("read token too large".into());
        }
        Ok(base64::prelude::BASE64_URL_SAFE_NO_PAD.encode(bytes))
    }
    pub fn decode(text: &str) -> Result<Self, String> {
        use base64::Engine;
        if text.len() > Self::MAX_HEADER_LEN {
            return Err("read token too large".into());
        }
        let bytes = base64::prelude::BASE64_URL_SAFE_NO_PAD
            .decode(text)
            .map_err(|e| e.to_string())?;
        let token: Self = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        token.validate()?;
        Ok(token)
    }
    pub fn validate(&self) -> Result<(), String> {
        if self.version != VERSION
            || self.database.is_empty()
            || self.group.is_empty()
            || self.incarnation.0 == 0
        {
            return Err("invalid or unsupported read token".into());
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Execution {
    NotStarted,
    Decided,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Origin {
    Application,
    Authorization,
    Admission,
    Host,
    Protocol,
}

/// Error semantics are explicit and independent of message text or code casing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Problem {
    pub status: u16,
    pub code: String,
    pub message: String,
    pub origin: Origin,
    pub execution: Execution,
    pub retryable: bool,
    // from_body preserves explicit null. Dropping that field on reload
    // would change the checksum of a persisted HTTP failure.
    #[serde(
        default,
        deserialize_with = "json::present_value",
        skip_serializing_if = "Option::is_none"
    )]
    pub details: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchHistory {
    pub group: String,
    pub incarnation: Incarnation,
}
impl WatchHistory {
    pub fn validate(&self) -> Result<(), String> {
        if self.group.is_empty() || self.incarnation.0 == 0 {
            return Err("watch history must be nonempty and initialized".into());
        }
        Ok(())
    }
}

impl Problem {
    pub fn validate(&self) -> Result<(), String> {
        if !(100..=999).contains(&self.status) {
            return Err("problem status must be an HTTP status code".into());
        }
        Ok(())
    }
    /// Conservative semantics for older peers that do not send extensions.
    pub fn from_body(status: u16, body: &[u8], retry_after_ms: Option<u64>) -> Self {
        let json: Value = json::parse_wire_json(body).unwrap_or(Value::Null);
        let decided = status == 422
            && json["ok"] == false
            && json["code"].is_string()
            && json["message"].is_string();
        let mut problem = Self {
            status,
            code: json["code"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| format!("status {status}")),
            message: json["message"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| String::from_utf8_lossy(body).into_owned()),
            origin: match status {
                401 | 403 => Origin::Authorization,
                422 if decided => Origin::Application,
                400 | 404 | 413 | 415 => Origin::Protocol,
                _ => Origin::Host,
            },
            execution: match status {
                400 | 401 | 403 | 404 | 413 | 415 => Execution::NotStarted,
                422 if decided => Execution::Decided,
                _ => Execution::Unknown,
            },
            retryable: matches!(status, 429 | 502 | 503 | 504) && json["code"] != "unavailable",
            details: json
                .get("details")
                .filter(|v| json::fits_depth(v, 0))
                .cloned(),
            retry_after_ms: None,
        };
        if let Some(value) = json.get("problem")
            && let Ok(explicit) = serde_json::from_value::<Self>(value.clone())
            && explicit.validate().is_ok()
            && explicit.status == status
        {
            problem = explicit;
        }
        // Mixed-version replies can contain both legacy and structured advice.
        // Each delay, including the HTTP header, is a lower bound.
        problem.retry_after_ms = problem
            .retry_after_ms
            .max(json["retry_after_ms"].as_u64())
            .max(retry_after_ms);
        // A query or watch can fail with a guest code of "overloaded".
        // Those 422s have no mutation receipt to distinguish their origin.
        if matches!(status, 429 | 503) && problem.code == "overloaded" {
            problem.origin = Origin::Admission;
            problem.execution = Execution::NotStarted;
        }
        problem
    }
}

/// Stable pagination coverage, shared even when a sync payload is opaque.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SyncBatch<W> {
    /// State machine required to install this snapshot or replay these entries.
    pub version: u32,
    pub since: u64,
    pub entries: Vec<SyncEntry<W>>,
    pub current: u64,
    pub snapshot: Option<SyncSnapshot>,
    pub incarnation: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SyncEntry<W> {
    pub index: u64,
    pub write: W,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SyncSnapshot {
    pub last_index: u64,
    /// The compressed snapshot follows the metadata frame on the wire.
    #[serde(skip)]
    pub bytes: Vec<u8>,
}
impl<W> SyncBatch<W> {
    /// Only this preview implements the required snapshot and delta semantics.
    pub fn supported_version(&self) -> bool {
        self.version == SYNC_VERSION
    }

    pub fn validate(&self, position: u64) -> Result<(), String> {
        if !self.supported_version() {
            return Err(format!("unsupported sync version {}", self.version));
        }
        if self.since != position || self.current < self.since {
            return Err("sync coverage does not continue local position".into());
        }
        let mut previous = position;
        for entry in &self.entries {
            if entry.index <= previous || entry.index > self.current {
                return Err("sync entries outside ordered coverage".into());
            }
            previous = entry.index;
        }
        if let Some(snapshot) = &self.snapshot
            && (snapshot.last_index < position
                || snapshot.last_index > self.current
                || !self.entries.is_empty())
        {
            return Err("invalid sync snapshot coverage".into());
        }
        Ok(())
    }
}

/// Retention acknowledgement shared with the engine, without an engine dependency.
#[derive(Clone, Copy, Debug)]
pub struct Acknowledgement {
    pub through: u64,
    pub abandon: bool,
    pub limit: u64,
}
impl Acknowledgement {
    pub fn through(through: u64) -> Self {
        Self {
            through,
            abandon: false,
            limit: ACK_LIMIT,
        }
    }
    pub fn abandoning(mut self) -> Self {
        self.abandon = true;
        self
    }
    pub fn limit(mut self, limit: u64) -> Self {
        self.limit = limit;
        self
    }
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
pub fn unhex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) {
        return None;
    }
    text.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| {
            let nibble = |b: u8| match b {
                b'0'..=b'9' => Some(b - b'0'),
                b'a'..=b'f' => Some(b - b'a' + 10),
                _ => None,
            };
            Some(nibble(pair[0])? * 16 + nibble(pair[1])?)
        })
        .collect()
}
pub fn request_id(incarnation: u64, epoch: u64, intent: &[u8]) -> String {
    format!("f1:{incarnation:016x}:{epoch}:{}", hex(intent))
}
pub fn session_request_id(
    incarnation: u64,
    epoch: u64,
    session: &[u8; 16],
    sequence: u64,
) -> String {
    format!("f2:{incarnation:016x}:{epoch}:{}:{sequence}", hex(session))
}

mod decimal {
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(n: &u64, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&n.to_string())
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
        let text = String::deserialize(d)?;
        let n = text.parse::<u64>().map_err(serde::de::Error::custom)?;
        if text != n.to_string() {
            return Err(serde::de::Error::custom("noncanonical counter"));
        }
        Ok(n)
    }
}
