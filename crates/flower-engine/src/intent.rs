//! The local intent log: queued mutations awaiting submission.
//!
//! A synced replica never commits shared state locally. Instead it stores
//! intents — method, arguments and stable request identity — in a
//! local-only database and submits them to the cloud. Each intent belongs
//! to exactly one followed database; submission can fail or be rejected,
//! and the intent stays queued until it commits or terminally fails.
//!
//! The log lives inside the ten-table layout: intents are records of the
//! reserved `$intents` collection keyed by big-endian sequence, the
//! `$intents_by_identity` index maps stable identities to sequences, and
//! the `$intent_seq`/`$intent_count` meta rows track the allocator and
//! the bound. Per-sequence meta rows remember a standalone receipt
//! observed before its authorized reply or a reply still awaiting sync.
//! Statuses stay readable keyed
//! by identity until the intent leaves the queue.
//!
//! Lifecycle: `queued` → `submitted` → `acknowledged` → `committed`, with
//! `failed` terminal from any live state and requeue back to `queued`
//! when a submission attempt never reached the cloud. Committed and
//! failed intents leave the queue through explicit drops after the sync
//! client observes them.

use flower_sdk::{Failure, Value, fail};
use serde_json::Value as Json;

use crate::error::{Error, HostResult, Result};
use crate::retry::HASH_LEN;

/// The local-only intent-log database.
pub const INTENT_DB: &[u8] = b"$intent-log";
/// The reserved intents collection.
const INTENTS_COLLECTION: &[u8] = b"$intents";
/// The identity lookup index.
const INTENTS_BY_IDENTITY: &[u8] = b"$intents_by_identity";
/// Last assigned sequence, `u64`.
const INTENT_SEQ: &[u8] = b"$intent_seq";
/// Live intent count, `u64`.
const INTENT_COUNT: &[u8] = b"$intent_count";

/// An intent's lifecycle status.
#[derive(Clone, Debug, PartialEq)]
pub enum IntentStatus {
    /// Stored locally, never submitted.
    Queued,
    /// Submitted, awaiting acknowledgement.
    Submitted,
    /// Acknowledged by the cloud, awaiting its effects on the replica.
    Acknowledged,
    /// Retry history is unavailable. Application evidence must resolve it; never re-key it.
    Unresolved { failure: Failure },
    /// Committed at a cloud revision.
    Committed {
        /// The committing revision.
        revision: u64,
    },
    /// Terminally failed with the cloud's outcome.
    Failed {
        /// The terminal failure.
        failure: Failure,
    },
}

impl IntentStatus {
    /// Whether `next` is a legal transition from `self`.
    pub fn can_transition_to(&self, next: &IntentStatus) -> bool {
        matches!(
            (self, next),
            (IntentStatus::Queued, IntentStatus::Submitted)
                | (
                    IntentStatus::Queued | IntentStatus::Submitted | IntentStatus::Acknowledged,
                    IntentStatus::Unresolved { .. }
                )
                | (
                    IntentStatus::Unresolved { .. },
                    IntentStatus::Committed { .. } | IntentStatus::Failed { .. }
                )
                | (IntentStatus::Queued, IntentStatus::Failed { .. })
                | (IntentStatus::Submitted, IntentStatus::Acknowledged)
                | (IntentStatus::Submitted, IntentStatus::Failed { .. })
                | (IntentStatus::Submitted, IntentStatus::Queued)
                | (IntentStatus::Acknowledged, IntentStatus::Committed { .. })
                | (IntentStatus::Acknowledged, IntentStatus::Failed { .. })
                | (IntentStatus::Acknowledged, IntentStatus::Queued)
        )
    }

    /// The status state name for encoding.
    fn name(&self) -> &'static str {
        match self {
            IntentStatus::Queued => "queued",
            IntentStatus::Submitted => "submitted",
            IntentStatus::Acknowledged => "acknowledged",
            IntentStatus::Unresolved { .. } => "unresolved",
            IntentStatus::Committed { .. } => "committed",
            IntentStatus::Failed { .. } => "failed",
        }
    }
}

/// Preserve the original `module/name` spelling whenever it is unambiguous.
/// A leading slash was never a valid alias. Use it to introduce the module's
/// byte length when the module itself contains a slash.
pub fn method_alias(module: &str, name: &str) -> String {
    if module.is_empty() || module.contains('/') {
        format!("/{}/{module}/{name}", module.len())
    } else {
        format!("{module}/{name}")
    }
}

/// Recover the exact module and method, including slashes in either component.
pub fn split_alias(alias: &str) -> Option<(&str, &str)> {
    let (module, name) = if let Some(framed) = alias.strip_prefix('/') {
        let (len, target) = framed.split_once('/')?;
        let (module, tail) = target.split_at_checked(len.parse().ok()?)?;
        (module, tail.strip_prefix('/')?)
    } else {
        alias.split_once('/')?
    };
    (!module.is_empty() && !name.is_empty()).then_some((module, name))
}

/// A queued intent: a locally stored mutation for later submission.
#[derive(Clone, Debug, PartialEq)]
pub struct Intent {
    /// Log sequence, assigned at enqueue.
    pub sequence: u64,
    /// Followed database identifier bytes.
    pub db: Vec<u8>,
    /// Target method alias. Use [`split_alias`] to read its components.
    pub alias: String,
    /// Canonical argument value.
    pub args: Value,
    /// Stable request identity bytes.
    pub identity: Vec<u8>,
    /// Fingerprint over business intent plus explicit preconditions.
    pub fingerprint: [u8; HASH_LEN],
    /// Revision the intent was written against, if any.
    pub expected_revision: Option<u64>,
    pub expected_entity_version: Option<flower_protocol::EntityVersion>,
    /// Lifecycle status.
    pub status: IntentStatus,
    /// Enqueue timestamp in milliseconds.
    pub enqueued_ms: u64,
}

/// The point in the database's history reached by an authorized success.
/// A snapshot can cover it after retention has removed the receipt.
#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
pub struct IntentAcknowledgement {
    pub incarnation: u64,
    pub revision: u64,
    pub position: u64,
}

impl IntentAcknowledgement {
    /// Does this view of the database already contain the authorized write?
    pub fn covered(self, read: &crate::storage::ReadTxn, db: &[u8]) -> Result<bool> {
        use crate::storage::meta;

        // A replay can name the destination and position zero before
        // this device has finished importing the rows at that revision.
        if self.incarnation == 0
            || (self.position == 0 && self.revision == 0)
            || !crate::placement::modules_ready(read, db)?
        {
            return Ok(false);
        }
        let history = crate::placement::History::read(read, db)?;
        // A move carries revisions forward but starts a different log.
        Ok(history.holds(self.incarnation)
            && read.meta_u64(db, meta::REVISION)? >= self.revision
            && (history.incarnation != self.incarnation
                || read.meta_u64(db, meta::APPLIED_LOG)? >= self.position))
    }
}

impl Intent {
    // Only the server can authorize a standalone replay. If sync got
    // there first, remember the arrival separately from the result.
    // Key by enqueue sequence so a reused request ID starts clean.
    pub(crate) fn arrival_key(&self) -> Vec<u8> {
        [b"arrival\0".as_slice(), &sequence_key(self.sequence)].concat()
    }

    pub(crate) fn acknowledgement_key(&self) -> Vec<u8> {
        [b"ack\0".as_slice(), &sequence_key(self.sequence)].concat()
    }

    /// Read the position to check against a newly installed database.
    /// Older acknowledged rows can only settle from a receipt.
    pub fn acknowledgement(
        &self,
        read: &crate::storage::ReadTxn,
    ) -> Result<Option<IntentAcknowledgement>> {
        if self.status != IntentStatus::Acknowledged {
            return Ok(None);
        }
        let Some(bytes) = read.meta(INTENT_DB, &self.acknowledgement_key())? else {
            return Ok(None);
        };
        let ack: IntentAcknowledgement = serde_json::from_slice(&bytes)
            .map_err(|error| Error::corrupt(format!("intent acknowledgement: {error}")))?;
        Ok(Some(ack))
    }

    /// Return the original successful revision once this replica includes the write.
    pub fn covered_revision(&self, read: &crate::storage::ReadTxn) -> Result<Option<u64>> {
        let Some(ack) = self.acknowledgement(read)? else {
            return Ok(None);
        };
        Ok(ack.covered(read, &self.db)?.then_some(ack.revision))
    }

    /// Sync has already seen this submission's effects. Keep retrying the
    /// same ID for authorization, but stop previewing it and dependent work.
    pub fn awaiting_authorization(&self, read: &crate::storage::ReadTxn) -> Result<bool> {
        Ok(self.status == IntentStatus::Submitted
            && (self.identity.starts_with(b"f1:") || self.expected_entity_version.is_some())
            && read
                .with_meta(INTENT_DB, &self.arrival_key(), |_| ())?
                .is_some())
    }
}

// The guest value model stores numbers as f64. Keep the existing encoding
// for small counters, but never round a write precondition or sequence key.
fn counter(value: u64) -> Value {
    if value <= crate::json::MAX_SAFE_INTEGER as u64 {
        Value::Number(value as f64)
    } else {
        Value::String(value.to_string())
    }
}

fn decode_counter(value: &Json) -> Result<u64> {
    let invalid = || Error::corrupt("invalid intent counter");
    match value {
        // Older intent logs used numbers for all counters.
        Json::Number(n) => n
            .as_u64()
            .or_else(|| {
                n.as_f64()
                    .filter(|n| *n >= 0.0 && *n <= u64::MAX as f64 && n.fract() == 0.0)
                    .map(|n| n as u64)
            })
            .ok_or_else(invalid),
        Json::String(text) if text.bytes().all(|b| b.is_ascii_digit()) => {
            text.parse().map_err(|_| invalid())
        }
        _ => Err(invalid()),
    }
}

/// Encode an intent as canonical JSON. Full-width counters outside the
/// safe integer range travel as decimal strings.
pub fn encode_intent(intent: &Intent) -> Result<Vec<u8>> {
    let mut map = std::collections::BTreeMap::new();
    map.insert("sequence", counter(intent.sequence));
    map.insert("db", Value::String(crate::hex::encode(&intent.db)));
    map.insert("alias", Value::String(intent.alias.clone()));
    map.insert("args", intent.args.clone());
    map.insert(
        "identity",
        Value::String(crate::hex::encode(&intent.identity)),
    );
    map.insert(
        "fingerprint",
        Value::String(crate::hex::encode(&intent.fingerprint)),
    );
    map.insert(
        "expected_revision",
        if let Some(version) = &intent.expected_entity_version {
            // Older submitters reject an object in this required member. They cannot
            // decode the row and lose its entity guard by ignoring an unknown field.
            Value::Object(std::collections::BTreeMap::from([
                ("entity".into(), Value::String(version.0.clone())),
                (
                    "revision".into(),
                    intent
                        .expected_revision
                        .map_or(Value::Null, |v| Value::String(v.to_string())),
                ),
            ]))
        } else {
            intent.expected_revision.map_or(Value::Null, counter)
        },
    );
    map.insert("status", encode_status(&intent.status)?);
    map.insert("enqueued_ms", counter(intent.enqueued_ms));
    crate::json::render_nested_record(map, &["status", "outcome"])
}

/// Decode an intent, rejecting malformed rows as corruption: the log is
/// engine-written, so garbage means storage failure, not guest input.
pub fn decode_intent(bytes: &[u8]) -> Result<Intent> {
    // The intent, status and outcome are storage metadata. Check args and
    // receipt details against the guest limit separately after reading them.
    let map = flower_protocol::json::parse_wire_json(bytes)
        .map_err(|error| Error::corrupt(format!("invalid intent: {error}")))?;
    let get = |name: &str| {
        map.get(name)
            .ok_or_else(|| Error::corrupt(format!("intent has no `{name}`")))
    };
    let text = |name: &str| {
        get(name)?
            .as_str()
            .ok_or_else(|| Error::corrupt(format!("intent `{name}` is not text")))
    };
    let sequence = decode_counter(get("sequence")?)?;
    let db = hex_decode(text("db")?)?;
    let alias = text("alias")?.to_owned();
    let args = intent_value(get("args")?)?;
    let identity = hex_decode(text("identity")?)?;
    let fingerprint = hex_decode(text("fingerprint")?)?
        .try_into()
        .map_err(|_| Error::corrupt("intent fingerprint has the wrong length"))?;
    let (expected_revision, expected_entity_version) = match get("expected_revision")? {
        Json::Null => (None, None),
        Json::Object(guard) if guard.len() == 2 => {
            let version = guard
                .get("entity")
                .and_then(Json::as_str)
                .map(|s| flower_protocol::EntityVersion(s.to_owned()))
                .filter(|v| v.is_valid())
                .ok_or_else(|| Error::corrupt("invalid guarded intent"))?;
            let revision = match guard.get("revision") {
                Some(Json::Null) => None,
                Some(r @ Json::String(_)) => Some(decode_counter(r)?),
                _ => return Err(Error::corrupt("missing guarded revision")),
            };
            (revision, Some(version))
        }
        revision => (Some(decode_counter(revision)?), None),
    };
    let status = decode_status(get("status")?)?;
    let enqueued_ms = decode_counter(get("enqueued_ms")?)?;
    Ok(Intent {
        sequence,
        db,
        alias,
        args,
        identity,
        fingerprint,
        expected_revision,
        expected_entity_version,
        status,
        enqueued_ms,
    })
}

/// Encode a lifecycle status with its attachment.
fn encode_status(status: &IntentStatus) -> Result<Value> {
    let mut map = std::collections::BTreeMap::new();
    map.insert(
        "state".to_string(),
        Value::String(status.name().to_string()),
    );
    match status {
        IntentStatus::Committed { revision } => {
            map.insert("revision".to_string(), counter(*revision));
        }
        IntentStatus::Failed { failure } | IntentStatus::Unresolved { failure } => {
            map.insert(
                "outcome".to_string(),
                crate::derived::failure_value(failure),
            );
        }
        _ => {}
    }
    Ok(Value::Object(map))
}

fn intent_value(value: &Json) -> Result<Value> {
    flower_protocol::json::from_json(value).map_err(Error::corrupt)
}

/// Decode a lifecycle status.
fn decode_status(value: &Json) -> Result<IntentStatus> {
    let state = value
        .get("state")
        .and_then(Json::as_str)
        .ok_or_else(|| Error::corrupt("intent status has no state"))?;
    match state {
        "queued" => Ok(IntentStatus::Queued),
        "submitted" => Ok(IntentStatus::Submitted),
        "acknowledged" => Ok(IntentStatus::Acknowledged),
        "committed" => {
            let revision = value
                .get("revision")
                .ok_or_else(|| Error::corrupt("committed intent has no revision"))?;
            Ok(IntentStatus::Committed {
                revision: decode_counter(revision)?,
            })
        }
        "failed" | "unresolved" => {
            let outcome = value
                .get("outcome")
                .ok_or_else(|| Error::corrupt("failed intent has no outcome"))?;
            let text = |name: &str| {
                outcome
                    .get(name)
                    .and_then(Json::as_str)
                    .ok_or_else(|| Error::corrupt(format!("failure result has no {name}")))
            };
            let mut failure = fail(text("code")?, text("message")?);
            failure.details = outcome
                .get("details")
                .filter(|v| !v.is_null())
                .map(intent_value)
                .transpose()?;
            Ok(if state == "unresolved" {
                IntentStatus::Unresolved { failure }
            } else {
                IntentStatus::Failed { failure }
            })
        }
        _ => Err(Error::corrupt("unknown intent state")),
    }
}

/// Decode a stored hex field, rejecting garbage as corruption.
fn hex_decode(text: &str) -> Result<Vec<u8>> {
    crate::hex::decode(text).ok_or_else(|| Error::corrupt("intent field is not hex"))
}

/// Sequence keys sort chronologically as raw bytes.
pub fn sequence_key(sequence: u64) -> [u8; 8] {
    sequence.to_be_bytes()
}

/// Resolve the intent collection and index IDs. Reads tolerate a
/// missing log; writes ensure it first.
pub fn intent_ids(read: &crate::storage::ReadTxn) -> Result<Option<(u32, u32)>> {
    let collection = read.intern_id(INTENT_DB, INTENTS_COLLECTION)?;
    let index = read.intern_id(INTENT_DB, INTENTS_BY_IDENTITY)?;
    match (collection, index) {
        (Some(collection), Some(index)) => Ok(Some((collection, index))),
        (None, None) => Ok(None),
        _ => Err(Error::corrupt("intent log is half initialized".to_string())),
    }
}

/// Intern the intent collection and index, returning their IDs.
pub fn ensure_intent_log(write: &crate::storage::WriteTxn) -> Result<(u32, u32)> {
    let collection = write.intern(INTENT_DB, INTENTS_COLLECTION)?;
    let index = write.intern(INTENT_DB, INTENTS_BY_IDENTITY)?;
    Ok((collection, index))
}

/// Read the allocator and live count.
pub fn intent_counters(read: &crate::storage::ReadTxn) -> Result<(u64, u64)> {
    Ok((
        read.meta_u64(INTENT_DB, INTENT_SEQ)?,
        read.meta_u64(INTENT_DB, INTENT_COUNT)?,
    ))
}

/// Check an enqueue against the bound, rejecting a full log loudly.
pub fn check_bound(count: u64, bound: usize) -> HostResult<()> {
    if count >= bound as u64 {
        return Err(fail(
            "intent_queue_full",
            format!("the intent log holds {count} intents against a bound of {bound}"),
        ));
    }
    Ok(())
}

/// Meta names for the intent counters, for engine writes.
pub fn seq_meta() -> &'static [u8] {
    INTENT_SEQ
}

/// Meta names for the intent counters, for engine writes.
pub fn count_meta() -> &'static [u8] {
    INTENT_COUNT
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Intent {
        Intent {
            sequence: 7,
            db: b"db".to_vec(),
            alias: "app/put".to_string(),
            args: Value::Null,
            identity: vec![1, 2, 3],
            fingerprint: [9u8; HASH_LEN],
            expected_revision: Some(12),
            expected_entity_version: None,
            status: IntentStatus::Committed { revision: 40 },
            enqueued_ms: 1_700_000_000_000,
        }
    }

    #[test]
    fn intents_round_trip() {
        let intent = sample();
        assert_eq!(
            decode_intent(&encode_intent(&intent).unwrap()).unwrap(),
            intent
        );
        let failed = Intent {
            status: IntentStatus::Failed {
                failure: fail("BOOM", "it broke"),
            },
            ..sample()
        };
        assert_eq!(
            decode_intent(&encode_intent(&failed).unwrap()).unwrap(),
            failed
        );
    }

    #[test]
    fn method_aliases_preserve_legacy_rows_and_validate_component_boundaries() {
        assert_eq!(method_alias("app", "put/all"), "app/put/all");
        assert_eq!(split_alias("app/put/all"), Some(("app", "put/all")));
        assert_eq!(
            split_alias(&method_alias("/é/", "/put")),
            Some(("/é/", "/put"))
        );
        assert_eq!(split_alias(&method_alias("", "3/app/put")), None);
        for invalid in [
            "app/",
            "/put",
            "/1/é/app/put",
            "/42/app/put",
            "/1/app/put",
            "/3/app/",
        ] {
            assert_eq!(split_alias(invalid), None);
        }
    }

    #[test]
    fn existing_intent_rows_keep_literal_guest_fields_and_canonical_bytes() {
        let row = concat!(
            r#"{"alias":"app/put","args":{"$serde_json::private::RawValue":"null","n":-0},"#,
            r#""db":"6462","enqueued_ms":1700000000000,"expected_revision":null,"#,
            r#""fingerprint":"0909090909090909090909090909090909090909090909090909090909090909","#,
            r#""identity":"010203","sequence":7,"status":{"outcome":{"code":"BOOM","#,
            r#""details":{"$serde_json::private::Number":"42"},"message":"it broke"},"state":"failed"}}"#,
        );
        let intent = decode_intent(row.as_bytes()).unwrap();
        assert_eq!(encode_intent(&intent).unwrap(), row.as_bytes());
        let missing = row.replace(r#""expected_revision":null,"#, "");
        assert!(decode_intent(missing.as_bytes()).is_err());
    }

    #[test]
    fn a_guest_refusal_at_the_abi_depth_limit_settles_and_reopens() {
        use flower_sdk::value::MAX_VALUE_DEPTH;

        let mut failure = fail("rejected", "nested details");
        failure.details =
            Some((0..MAX_VALUE_DEPTH - 2).fold(Value::Null, |v, _| Value::Array(vec![v])));
        flower_sdk::abi::encode_err(&failure).validate().unwrap();
        assert_settles_and_reopens(failure);
    }

    #[test]
    fn a_native_patch_refusal_at_the_depth_limit_settles_and_reopens() {
        use flower_sdk::value::MAX_VALUE_DEPTH;

        let mut failure = fail("rejected", "nested patch details");
        failure.details =
            Some((0..MAX_VALUE_DEPTH - 1).fold(Value::Null, |v, _| Value::Array(vec![v])));
        let bytes = crate::patch::encode_failure(&failure).unwrap();
        assert_settles_and_reopens(crate::patch::decode_failure(&bytes).unwrap());
    }

    #[test]
    fn receipt_details_get_their_own_guest_depth_budget() {
        use crate::retry::{FailureData, Outcome, Receipt};
        use flower_sdk::value::MAX_VALUE_DEPTH;

        // Receipt details arrive as a separately encoded application value.
        let details = (0..MAX_VALUE_DEPTH).fold(Value::Null, |v, _| Value::Array(vec![v]));
        let receipt = Receipt {
            entity_target: None,
            result: Some(Outcome::Failure(FailureData {
                code: "rejected".into(),
                message: "nested receipt details".into(),
                details: Some(crate::json::render(&details).unwrap()),
            })),
            fingerprint: [0; HASH_LEN],
            floor: 1,
            expires_at: 0,
            committed: None,
        };
        let failure = receipt.decoded_outcome().unwrap().unwrap().unwrap_err();
        assert_eq!(failure.details, Some(details));
        assert_settles_and_reopens(failure);
    }

    fn assert_settles_and_reopens(failure: Failure) {
        use crate::{GroupStore, engine::Engine};

        let status = IntentStatus::Failed { failure };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("device.redb");
        {
            let mut engine = Engine::new(GroupStore::create(&path).unwrap());
            engine
                .enqueue_intent(
                    b"db",
                    "app/put",
                    &Value::Null,
                    b"f2:test",
                    &[0; 32],
                    None,
                    1,
                )
                .unwrap();
            engine
                .mark_intent(b"f2:test", IntentStatus::Submitted)
                .unwrap();
            let staged = engine.store().begin_staged().unwrap();
            Engine::settle_intent_in(&staged, b"f2:test", status.clone()).unwrap();
            staged.commit().unwrap();
        }
        let engine = Engine::new(GroupStore::create(path).unwrap());
        assert_eq!(
            engine.get_intent(b"f2:test").unwrap().unwrap().status,
            status
        );
    }

    #[test]
    fn intent_arguments_keep_the_guest_depth_limit() {
        let mut intent = sample();
        intent.args =
            (0..flower_sdk::value::MAX_VALUE_DEPTH).fold(Value::Null, |v, _| Value::Array(vec![v]));
        let bytes = encode_intent(&intent).unwrap();
        assert_eq!(decode_intent(&bytes).unwrap(), intent);
        let too_deep = String::from_utf8(bytes).unwrap().replace("null", "[null]");
        assert!(decode_intent(too_deep.as_bytes()).is_err());
        intent.args = Value::Array(vec![intent.args]);
        assert!(encode_intent(&intent).is_err());
    }

    #[test]
    fn unresolved_failures_keep_the_guest_depth_limit() {
        let mut intent = sample();
        let details = (0..flower_sdk::value::MAX_VALUE_DEPTH)
            .fold(Value::from("leaf"), |v, _| Value::Array(vec![v]));
        let mut failure = fail("retry", "check receipt");
        failure.details = Some(details.clone());
        intent.status = IntentStatus::Unresolved {
            failure: failure.clone(),
        };
        let bytes = encode_intent(&intent).unwrap();
        assert_eq!(decode_intent(&bytes).unwrap(), intent);
        let too_deep = String::from_utf8(bytes)
            .unwrap()
            .replace(r#""leaf""#, r#"["leaf"]"#);
        assert!(decode_intent(too_deep.as_bytes()).is_err());
        failure.details = Some(Value::Array(vec![details]));
        intent.status = IntentStatus::Unresolved { failure };
        assert!(encode_intent(&intent).is_err());
    }

    #[test]
    fn intent_counters_preserve_full_width_revisions_and_sequences() {
        let intent = Intent {
            sequence: (1 << 53) + 1,
            expected_revision: Some((1 << 53) + 3),
            status: IntentStatus::Committed {
                revision: u64::MAX - 1,
            },
            enqueued_ms: u64::MAX,
            ..sample()
        };
        assert_eq!(
            decode_intent(&encode_intent(&intent).unwrap()).unwrap(),
            intent
        );
    }

    #[test]
    fn intent_counters_read_legacy_numbers_and_reject_invalid_values() {
        let legacy = 1u64 << 53;
        assert_eq!(decode_counter(&Json::from(legacy as f64)).unwrap(), legacy);
        for invalid in [
            Json::from(-1.0),
            Json::from(1.5),
            Json::String("+42".into()),
            Json::String("18446744073709551616".into()),
        ] {
            assert!(decode_counter(&invalid).is_err());
        }
    }
    #[test]
    fn guarded_intents_persist_both_guards_in_a_legacy_incompatible_slot() {
        let intent = Intent {
            expected_revision: Some(u64::MAX),
            expected_entity_version: Some(flower_protocol::EntityVersion("opaque".into())),
            ..sample()
        };
        let bytes = encode_intent(&intent).unwrap();
        assert_eq!(decode_intent(&bytes).unwrap(), intent);
        let wire: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert!(wire["expected_revision"].is_object());
        let ordinary = encode_intent(&sample()).unwrap();
        let wire: serde_json::Value = serde_json::from_slice(&ordinary).unwrap();
        assert_eq!(wire["expected_revision"], 12);
    }

    #[test]
    fn intents_reject_garbage() {
        assert!(decode_intent(b"1").is_err());
        assert!(decode_intent(b"{}").is_err());
    }

    #[test]
    fn transitions_follow_the_lifecycle() {
        let queued = IntentStatus::Queued;
        assert!(queued.can_transition_to(&IntentStatus::Submitted));
        assert!(!queued.can_transition_to(&IntentStatus::Committed { revision: 1 }));
        assert!(!queued.can_transition_to(&IntentStatus::Queued));
        let committed = IntentStatus::Committed { revision: 1 };
        assert!(!committed.can_transition_to(&IntentStatus::Queued));
        let submitted = IntentStatus::Submitted;
        assert!(submitted.can_transition_to(&IntentStatus::Queued));
    }

    #[test]
    fn hex_fields_reject_garbage() {
        assert_eq!(hex_decode("00abff").unwrap(), vec![0x00, 0xAB, 0xFF]);
        assert!(hex_decode("abc").is_err());
        assert!(hex_decode("zz").is_err());
    }
}
