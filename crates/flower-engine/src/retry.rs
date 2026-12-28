//! Retry identities, receipts and replay decisions.
//!
//! Scoped identities (`incarnation`, `epoch`, intent bytes) address the
//! `receipts` table; the stored receipt carries the committed result, the
//! intent fingerprint and floor metadata. [`admit`] is the pure
//! admit/replay/reject decision: current authorization precedes replay,
//! wrong history and retired epochs reject without execution, expired
//! receipts read as unavailable history (execute afresh), and a reused
//! identity with a different fingerprint is a conflict. Unscoped caller IDs
//! address the same table under [`UNSCOPED_PREFIX`]: first result wins
//! until [`IDEMPOTENCY_TTL_MS`] past the call timestamp, with no
//! fingerprint conflict check. [`UnscopedDedup`] is the bounded in-memory
//! fast path in front of the table; work can execute again for keys that
//! expired or were purged.

use crate::error::{Error, Result};
use crate::storage::keys::{Reader, push_sized};

/// Length of a SHA-256 fingerprint or content hash.
pub const HASH_LEN: usize = 32;

/// Receipt-key namespace for unscoped caller IDs: prefix plus the raw
/// key. Scoped identities keep their bare encoding; the prefix keeps
/// the namespaces apart. A hostile caller could still craft a scoped
/// identity whose encoding collides, but scoped identities already
/// assume cooperative callers.
pub const UNSCOPED_PREFIX: &[u8] = b"unscoped\x00";

/// How long an unscoped idempotency receipt replays: 24 hours past
/// the call timestamp. Past expiry the key misses and the work
/// executes afresh; purging reclaims the rows.
pub const IDEMPOTENCY_TTL_MS: u64 = 86_400_000;

/// Namespace a caller idempotency key for the receipts table.
pub fn unscoped_identity_key(key: &[u8]) -> Vec<u8> {
    let mut namespaced = Vec::with_capacity(UNSCOPED_PREFIX.len() + key.len());
    namespaced.extend_from_slice(UNSCOPED_PREFIX);
    namespaced.extend_from_slice(key);
    namespaced
}

/// Stored-result tag: successful value, canonical JSON bytes.
pub const RESULT_VALUE: u8 = 0x00;
/// Stored-result tag: business failure.
pub const RESULT_FAILURE: u8 = 0x01;
/// Stored-result tag: released by session acknowledgement. The floor stays,
/// so the identity can neither replay a result nor execute again.
pub const RESULT_RELEASED: u8 = 0x02;

/// A scoped retry identity: history incarnation, session epoch and the
/// caller's stable intent bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopedIdentity {
    /// History incarnation the intent was written against.
    pub incarnation: u64,
    /// Session epoch the intent was written against.
    pub epoch: u64,
    /// Stable intent bytes chosen by the caller.
    pub intent: Vec<u8>,
}

impl ScopedIdentity {
    /// Encode the identity bytes stored after the database prefix:
    /// incarnation, epoch, length-prefixed intent.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let len =
            u32::try_from(self.intent.len()).map_err(|_| Error::corrupt("intent too long"))?;
        let mut encoded = Vec::with_capacity(self.intent.len() + 20);
        encoded.extend_from_slice(&self.incarnation.to_be_bytes());
        encoded.extend_from_slice(&self.epoch.to_be_bytes());
        encoded.extend_from_slice(&len.to_be_bytes());
        encoded.extend_from_slice(&self.intent);
        Ok(encoded)
    }

    /// Decode identity bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut reader = Reader::new(bytes);
        let incarnation = read_u64(&mut reader)?;
        let epoch = read_u64(&mut reader)?;
        let intent = reader.sized()?;
        if reader.pos() != bytes.len() {
            return Err(Error::corrupt("bad identity length"));
        }
        Ok(ScopedIdentity {
            incarnation,
            epoch,
            intent,
        })
    }
}

/// A stored business failure: code, message and optional JSON details.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailureData {
    /// Stable machine-readable code.
    pub code: String,
    /// Human-readable message.
    pub message: String,
    /// Optional canonical JSON details.
    pub details: Option<Vec<u8>>,
}

/// A stored result: value or business failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Successful value, canonical JSON bytes.
    Value(Vec<u8>),
    /// Business failure.
    Failure(FailureData),
}

/// Encode a result blob: tag plus payload. Shared by receipts and intents.
pub fn encode_outcome_blob(outcome: &Outcome) -> Result<Vec<u8>> {
    let mut encoded = Vec::new();
    match outcome {
        Outcome::Value(bytes) => {
            encoded.push(RESULT_VALUE);
            push_sized(&mut encoded, bytes)?;
        }
        Outcome::Failure(failure) => {
            encoded.push(RESULT_FAILURE);
            push_sized(&mut encoded, failure.code.as_bytes())?;
            push_sized(&mut encoded, failure.message.as_bytes())?;
            match &failure.details {
                None => encoded.push(0x00),
                Some(details) => {
                    encoded.push(0x01);
                    push_sized(&mut encoded, details)?;
                }
            }
        }
    }
    Ok(encoded)
}

/// Decode a result blob, returning the outcome and bytes consumed.
pub fn decode_outcome_blob(bytes: &[u8]) -> Result<(Outcome, usize)> {
    let mut reader = Reader::new(bytes);
    let tag = reader.byte()?;
    let outcome = match tag {
        RESULT_VALUE => Outcome::Value(reader.sized()?),
        RESULT_FAILURE => {
            let code = read_string(&mut reader)?;
            let message = read_string(&mut reader)?;
            let details = match reader.byte()? {
                0x00 => None,
                0x01 => Some(reader.sized()?),
                _ => return Err(Error::corrupt("bad details flag")),
            };
            Outcome::Failure(FailureData {
                code,
                message,
                details,
            })
        }
        _ => return Err(Error::corrupt("unknown outcome tag")),
    };
    Ok((outcome, reader.pos()))
}

fn read_string(reader: &mut Reader) -> Result<String> {
    let bytes = reader.sized()?;
    String::from_utf8(bytes).map_err(|_| Error::corrupt("outcome text is not UTF-8"))
}

fn read_u64(reader: &mut Reader) -> Result<u64> {
    let hi = reader.u32()? as u64;
    let lo = reader.u32()? as u64;
    Ok((hi << 32) | lo)
}

/// Receipt trailer tag: the revision and log position the receipt's
/// outcome committed at follow.
const TRAILER_COMMITTED: u8 = 0x01;

/// Where a receipt's outcome committed: the database revision it left
/// (unchanged by a business failure, which bumps none) and the log
/// position of its entry. Recorded at apply, the one place both are
/// known, so every member, synced device and restore replay records
/// the same values, and a replay answers with them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Committed {
    /// Database revision after the outcome committed.
    pub revision: u64,
    /// Log position of the entry that committed it.
    pub position: u64,
}

/// Authorization scope retained for a conditional command's result, so even
/// an in-memory replay checks the current visibility of the original target.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntityTarget {
    pub(crate) collection: u32,
    pub(crate) key: Vec<u8>,
    pub(crate) request: [u8; HASH_LEN],
    pub(crate) redaction: Option<[u8; HASH_LEN]>,
}

/// A stored receipt: committed result, intent fingerprint and floor
/// metadata, and where the result committed. A `None` result is a
/// released receipt: the floor stays so the identity can neither replay
/// nor execute again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receipt {
    /// Committed result, or `None` once session acknowledgement releases it.
    pub result: Option<Outcome>,
    /// Fingerprint over business intent plus explicit preconditions —
    /// never refreshed credentials.
    pub fingerprint: [u8; HASH_LEN],
    /// Retention floor this receipt counts toward.
    pub floor: u64,
    /// Expiry instant, or zero for no expiry. Expired receipts read as
    /// unavailable history, not as proof the work failed.
    pub expires_at: u64,
    /// Where the result committed: stamped at apply. `None` for receipts
    /// as prepared (before apply, or staged in a writer's scratch), for
    /// local-only databases, which have no log, and for receipts written
    /// before stamping existed, which replay with the database's
    /// current revision and no position.
    pub committed: Option<Committed>,
    /// Effective entity target when conditional.
    pub entity_target: Option<Box<EntityTarget>>,
}

impl Receipt {
    /// Match the guarded request after the caller received an authorized acknowledgement.
    pub fn matches_entity_request(&self, fingerprint: &[u8; HASH_LEN]) -> bool {
        self.entity_target.as_ref().is_some_and(|target| {
            target.request == crate::entity::outer_request_proof(*fingerprint)
        })
    }

    /// Content proof of the receipt as prepared, and its separately assigned commit stamp.
    /// The digest binds the encoded outcome, ownership/intent fingerprint and retention fields.
    pub fn replay_evidence(mut self) -> Result<([u8; HASH_LEN], Option<Committed>)> {
        use sha2::{Digest, Sha256};
        let stamp = self.committed.take();
        Ok((Sha256::digest(self.encode()?).into(), stamp))
    }

    /// The original decoded value or business failure. A released receipt has no outcome.
    pub fn decoded_outcome(&self) -> Result<Option<crate::error::HostResult<flower_sdk::Value>>> {
        use crate::json::parse_value;
        Ok(match self.result.as_ref() {
            None => None,
            Some(Outcome::Value(json)) => Some(Ok(parse_value(json)?)),
            Some(Outcome::Failure(data)) => {
                let mut failure = flower_sdk::fail(data.code.clone(), data.message.clone());
                failure.details = data.details.as_deref().map(parse_value).transpose()?;
                Some(Err(failure))
            }
        })
    }

    /// Encode the receipt value: result blob (or the released tag),
    /// fingerprint, floor, expiry, then, once stamped, the committed
    /// trailer (tag, revision, position).
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut encoded = match &self.result {
            None => vec![RESULT_RELEASED],
            Some(outcome) => encode_outcome_blob(outcome)?,
        };
        encoded.extend_from_slice(&self.fingerprint);
        encoded.extend_from_slice(&self.floor.to_be_bytes());
        encoded.extend_from_slice(&self.expires_at.to_be_bytes());
        if let Some(committed) = self.committed {
            encoded.push(TRAILER_COMMITTED);
            encoded.extend_from_slice(&committed.revision.to_be_bytes());
            encoded.extend_from_slice(&committed.position.to_be_bytes());
        }
        if let Some(target) = &self.entity_target {
            encoded.push(if target.redaction.is_some() { 3 } else { 2 });
            encoded.extend_from_slice(&target.collection.to_be_bytes());
            push_sized(&mut encoded, &target.key)?;
            encoded.extend_from_slice(&target.request);
            if let Some(redaction) = target.redaction {
                encoded.extend_from_slice(&redaction);
            }
        }
        Ok(encoded)
    }

    /// Re-encode a receipt value with where its result committed.
    pub fn stamp(bytes: &[u8], committed: Committed) -> Result<Vec<u8>> {
        let mut receipt = Receipt::decode(bytes)?;
        receipt.committed = Some(committed);
        receipt.encode()
    }

    /// Decode a receipt value.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.is_empty() {
            return Err(Error::corrupt("truncated receipt"));
        }
        let (result, pos) = match bytes[0] {
            RESULT_RELEASED => (None, 1),
            RESULT_VALUE | RESULT_FAILURE => {
                let (outcome, consumed) = decode_outcome_blob(bytes)?;
                (Some(outcome), consumed)
            }
            _ => return Err(Error::corrupt("unknown receipt tag")),
        };
        // Receipts written before stamping end at the expiry.
        let rest = bytes.get(pos..).unwrap_or(&[]);
        if rest.len() < HASH_LEN + 16 {
            return Err(Error::corrupt("bad receipt tail"));
        }
        let mut fingerprint = [0u8; HASH_LEN];
        fingerprint.copy_from_slice(&rest[..HASH_LEN]);
        let mut tail = Reader::new(&rest[HASH_LEN..]);
        let floor = tail.u64()?;
        let expires_at = tail.u64()?;
        let mut committed = None;
        let mut entity_target = None;
        while tail.remaining() != 0 {
            match tail.byte()? {
                TRAILER_COMMITTED if committed.is_none() && entity_target.is_none() => {
                    committed = Some(Committed {
                        revision: tail.u64()?,
                        position: tail.u64()?,
                    });
                }
                tag @ (2 | 3) if entity_target.is_none() => {
                    entity_target = Some(Box::new(EntityTarget {
                        collection: tail.u32()?,
                        key: tail.sized()?,
                        request: tail.bytes(32)?.try_into().expect("32 request bytes"),
                        redaction: if tag == 3 {
                            Some(tail.bytes(32)?.try_into().expect("32 digest bytes"))
                        } else {
                            None
                        },
                    }));
                }
                _ => return Err(Error::corrupt("unknown receipt trailer")),
            }
        }
        Ok(Receipt {
            entity_target,
            result,
            fingerprint,
            floor,
            expires_at,
            committed,
        })
    }

    /// Whether the receipt has expired at `now`. Zero never expires.
    pub fn expired(&self, now: u64) -> bool {
        self.expires_at != 0 && now >= self.expires_at
    }
}

/// Why an identity was rejected without execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RejectReason {
    /// Current authorization failed; checked before any replay.
    Unauthorized,
    /// The identity belongs to a different history incarnation.
    WrongHistory,
    /// The identity's epoch is below the retention floor.
    Retired,
    /// The identity was reused with a different fingerprint.
    Conflict,
    /// Session acknowledgement released the result; the floor forbids
    /// both replay and re-execution.
    Released,
}

/// The admit decision for one scoped identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Admit {
    /// A matching receipt exists: return the authorized original result.
    Replay(Receipt),
    /// Admissible and new (or expired): evaluate and commit with a receipt.
    Execute,
    /// Reject without execution.
    Reject(RejectReason),
}

/// Decide admission for a scoped identity against the database's history
/// (its incarnation and those it carried in through moves), retention
/// floor, clock, authorization state and any stored receipt.
pub fn admit(
    history: &crate::placement::History,
    floor: u64,
    now: u64,
    authorized: bool,
    identity: &ScopedIdentity,
    fingerprint: &[u8; HASH_LEN],
    stored: Option<&Receipt>,
) -> Admit {
    if !authorized {
        return Admit::Reject(RejectReason::Unauthorized);
    }
    if !history.holds(identity.incarnation) {
        return Admit::Reject(RejectReason::WrongHistory);
    }
    if identity.epoch < floor {
        return Admit::Reject(RejectReason::Retired);
    }
    let Some(receipt) = stored else {
        return Admit::Execute;
    };
    if receipt.expired(now) {
        return Admit::Execute;
    }
    match &receipt.result {
        None => Admit::Reject(RejectReason::Released),
        Some(_) if receipt.fingerprint != *fingerprint => Admit::Reject(RejectReason::Conflict),
        Some(_) => Admit::Replay(receipt.clone()),
    }
}

/// Default budget for the in-memory unscoped receipt cache.
pub const DEFAULT_DEDUP_CACHE_BYTES: usize = 16 * 1024 * 1024;

/// Occupancy of the in-memory unscoped receipt cache.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DedupCacheStats {
    /// Retained outcomes.
    pub entries: usize,
    /// Estimated retained bytes, including both copies of each key.
    pub bytes: usize,
    /// Byte budget. Zero disables the cache.
    pub budget: usize,
}

#[derive(Clone, Debug)]
struct CachedResult {
    result: Vec<u8>,
    expires_at: u64,
    sequence: u64,
}

impl CachedResult {
    fn bytes(&self, id: &[u8]) -> usize {
        // Both maps store the ID. Include their entry and allocator overhead.
        2 * (size_of::<Vec<u8>>() + id.len()) + size_of::<Self>() + 64 + self.result.capacity()
    }
}

/// Bounded in-memory deduplication for unscoped caller IDs: the fast
/// path in front of the durable receipts table. Eviction is
/// oldest-inserted-first, and entries expire at their stored horizon;
/// work can execute again after collection, expiry or purge.
#[derive(Debug, Default)]
pub struct UnscopedDedup {
    capacity: usize,
    budget: usize,
    bytes: usize,
    sequence: u64,
    // Removing an expired ID during a purge must not walk the whole cache.
    order: std::collections::BTreeMap<u64, Vec<u8>>,
    results: std::collections::HashMap<Vec<u8>, CachedResult>,
}

impl Clone for UnscopedDedup {
    fn clone(&self) -> Self {
        let results = self.results.clone();
        // A cloned result Vec can have less spare capacity than the original.
        // Eviction subtracts the clone's actual capacity from this total.
        let bytes = results.iter().map(|(id, cached)| cached.bytes(id)).sum();
        Self {
            capacity: self.capacity,
            budget: self.budget,
            bytes,
            sequence: self.sequence,
            order: self.order.clone(),
            results,
        }
    }
}

impl UnscopedDedup {
    /// Create a deduplicator retaining at most `capacity` results.
    /// Zero capacity retains nothing.
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            budget: usize::MAX,
            ..Default::default()
        }
    }

    /// Retain the newest results fitting this byte budget.
    pub fn with_budget(budget: usize) -> Self {
        Self {
            capacity: usize::MAX,
            budget,
            ..Default::default()
        }
    }

    /// Apply a new budget immediately.
    pub fn set_budget(&mut self, bytes: usize) {
        self.budget = bytes;
        self.trim();
        self.results.shrink_to_fit();
    }

    /// Current occupancy and budget.
    pub fn stats(&self) -> DedupCacheStats {
        DedupCacheStats {
            entries: self.len(),
            bytes: self.bytes,
            budget: self.budget,
        }
    }

    /// Look up a retained result by caller ID, missing on expiry.
    pub fn get(&self, id: &[u8], now: u64) -> Option<&Vec<u8>> {
        let cached = self.results.get(id)?;
        (cached.expires_at == 0 || now < cached.expires_at).then_some(&cached.result)
    }

    /// Retain a result until `expires_at`, evicting oldest entries
    /// beyond budget. Re-inserting an ID refreshes its result
    /// without moving its slot.
    pub fn insert(&mut self, id: &[u8], result: Vec<u8>, expires_at: u64) {
        let mut cached = CachedResult {
            result,
            expires_at,
            sequence: 0,
        };
        let bytes = cached.bytes(id);
        if self.capacity == 0 || bytes > self.budget {
            self.remove(id);
            return;
        }
        if let Some(previous) = self.results.remove(id) {
            self.bytes -= previous.bytes(id);
            cached.sequence = previous.sequence;
        } else {
            self.sequence += 1;
            cached.sequence = self.sequence;
            self.order.insert(cached.sequence, id.to_vec());
        }
        self.bytes += bytes;
        self.results.insert(id.to_vec(), cached);
        self.trim();
    }

    fn trim(&mut self) {
        while self.bytes > self.budget || self.len() > self.capacity {
            let (_, id) = self.order.pop_first().expect("cached ID");
            let cached = self.results.remove(&id).expect("retained result");
            self.bytes -= cached.bytes(&id);
        }
    }

    /// Drop one retained result and its eviction slot.
    pub fn remove(&mut self, id: &[u8]) {
        if let Some(cached) = self.results.remove(id) {
            self.order.remove(&cached.sequence);
            self.bytes -= cached.bytes(id);
        }
    }

    /// Drop every retained result whose ID starts with `scope`, with
    /// its eviction slot.
    pub fn forget_scope(&mut self, scope: &[u8]) {
        self.results.retain(|id, cached| {
            if id.starts_with(scope) {
                self.bytes -= cached.bytes(id);
                self.order.remove(&cached.sequence);
                false
            } else {
                true
            }
        });
    }

    /// Retained entry count.
    pub fn len(&self) -> usize {
        self.results.len()
    }

    /// Whether nothing is retained.
    pub fn is_empty(&self) -> bool {
        self.results.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity() -> ScopedIdentity {
        ScopedIdentity {
            incarnation: 3,
            epoch: 40,
            intent: b"intent-1".to_vec(),
        }
    }

    fn receipt() -> Receipt {
        Receipt {
            result: Some(Outcome::Value(b"{}".to_vec())),
            fingerprint: [9u8; HASH_LEN],
            floor: 40,
            expires_at: 0,
            entity_target: None,
            committed: None,
        }
    }

    #[test]
    fn identities_round_trip() {
        let encoded = identity().encode().unwrap();
        assert_eq!(ScopedIdentity::decode(&encoded).unwrap(), identity());
        assert!(ScopedIdentity::decode(&encoded[..10]).is_err());
        let mut long = encoded.clone();
        long.push(0x00);
        assert!(ScopedIdentity::decode(&long).is_err());
    }

    #[test]
    fn outcomes_round_trip() {
        for outcome in [
            Outcome::Value(b"{}".to_vec()),
            Outcome::Failure(FailureData {
                code: "BUSY".to_string(),
                message: "try again".to_string(),
                details: Some(b"{}".to_vec()),
            }),
            Outcome::Failure(FailureData {
                code: "BUSY".to_string(),
                message: "try again".to_string(),
                details: None,
            }),
        ] {
            let encoded = encode_outcome_blob(&outcome).unwrap();
            let (decoded, consumed) = decode_outcome_blob(&encoded).unwrap();
            assert_eq!(consumed, encoded.len());
            assert_eq!(decoded, outcome);
        }
        assert!(decode_outcome_blob(&[0x09]).is_err());
        assert!(decode_outcome_blob(&[]).is_err());
    }

    #[test]
    fn receipts_round_trip_with_release() {
        let encoded = receipt().encode().unwrap();
        assert_eq!(Receipt::decode(&encoded).unwrap(), receipt());
        let released = Receipt {
            result: None,
            ..receipt()
        };
        let encoded = released.encode().unwrap();
        assert_eq!(Receipt::decode(&encoded).unwrap(), released);
        assert!(Receipt::decode(&[]).is_err());
        assert!(Receipt::decode(&encoded[..encoded.len() - 1]).is_err());
    }

    #[test]
    fn stamped_receipts_round_trip_and_unstamped_ones_still_decode() {
        let committed = Committed {
            revision: 17,
            position: 4_242,
        };
        // A receipt written before stamping existed: the old encoding,
        // byte for byte, decodes with nothing committed.
        let old = receipt().encode().unwrap();
        assert!(
            old.ends_with(&0u64.to_be_bytes()),
            "the old tail ends at the expiry"
        );
        assert_eq!(Receipt::decode(&old).unwrap().committed, None);
        // Stamping appends the trailer and keeps everything else.
        let stamped = Receipt::stamp(&old, committed).unwrap();
        assert_eq!(&stamped[..old.len()], &old[..]);
        assert_eq!(stamped.len(), old.len() + 17);
        let decoded = Receipt::decode(&stamped).unwrap();
        assert_eq!(decoded.committed, Some(committed));
        assert_eq!(
            Receipt {
                committed: None,
                ..decoded.clone()
            },
            receipt()
        );
        // Released receipts keep their stamp too.
        let released = Receipt {
            result: None,
            ..decoded
        };
        assert_eq!(
            Receipt::decode(&released.encode().unwrap()).unwrap(),
            released
        );
        // A truncated or retagged trailer is corruption, not a miss.
        assert!(Receipt::decode(&stamped[..stamped.len() - 1]).is_err());
        let mut retagged = stamped.clone();
        retagged[old.len()] = 0x7f;
        assert!(Receipt::decode(&retagged).is_err());
    }

    /// The history of a database at `incarnation` that never moved.
    fn at(incarnation: u64) -> crate::placement::History {
        crate::placement::History {
            incarnation,
            earlier: Vec::new(),
        }
    }

    #[test]
    fn admit_covers_the_matrix() {
        let id = identity();
        let fp = [9u8; HASH_LEN];
        let stored = receipt();
        // Replay path.
        assert_eq!(
            admit(&at(3), 40, 100, true, &id, &fp, Some(&stored)),
            Admit::Replay(stored.clone())
        );
        // Authorization precedes replay.
        assert_eq!(
            admit(&at(3), 40, 100, false, &id, &fp, Some(&stored)),
            Admit::Reject(RejectReason::Unauthorized)
        );
        // Wrong history, with or without a receipt.
        assert_eq!(
            admit(&at(4), 40, 100, true, &id, &fp, Some(&stored)),
            Admit::Reject(RejectReason::WrongHistory)
        );
        assert_eq!(
            admit(&at(4), 40, 100, true, &id, &fp, None),
            Admit::Reject(RejectReason::WrongHistory)
        );
        // An identity of the history the database moved in with stays
        // its own.
        let moved = crate::placement::History {
            incarnation: 4,
            earlier: vec![3],
        };
        assert_eq!(
            admit(&moved, 40, 100, true, &id, &fp, Some(&stored)),
            Admit::Replay(stored.clone())
        );
        // Retired epoch.
        assert_eq!(
            admit(&at(3), 41, 100, true, &id, &fp, None),
            Admit::Reject(RejectReason::Retired)
        );
        // Fresh identity executes.
        assert_eq!(admit(&at(3), 40, 100, true, &id, &fp, None), Admit::Execute);
        // Expired receipts read as unavailable history.
        let mut expired = stored.clone();
        expired.expires_at = 100;
        assert_eq!(
            admit(&at(3), 40, 100, true, &id, &fp, Some(&expired)),
            Admit::Execute
        );
        // Released identities can neither replay nor execute.
        let released = Receipt {
            result: None,
            ..stored.clone()
        };
        assert_eq!(
            admit(&at(3), 40, 100, true, &id, &fp, Some(&released)),
            Admit::Reject(RejectReason::Released)
        );
        // Reused identity with a different fingerprint conflicts.
        assert_eq!(
            admit(&at(3), 40, 100, true, &id, &[1u8; HASH_LEN], Some(&stored)),
            Admit::Reject(RejectReason::Conflict)
        );
    }

    #[test]
    fn cloned_retry_cache_releases_its_own_allocations() {
        let mut cache = UnscopedDedup::with_budget(DEFAULT_DEDUP_CACHE_BYTES);
        let mut result = Vec::with_capacity(4096);
        result.push(1);
        cache.insert(b"one", result, 0);
        let mut copy = cache.clone();
        copy.remove(b"one");
        assert_eq!(copy.stats().bytes, 0);
        copy.set_budget(0);
        assert_eq!(cache.get(b"one", 0), Some(&vec![1]));
    }

    #[test]
    fn retry_cache_charges_keys_and_payloads_and_evicts_by_bytes() {
        let mut cache = UnscopedDedup::with_budget(DEFAULT_DEDUP_CACHE_BYTES);
        cache.insert(b"one", vec![1], 0);
        let first = cache.stats().bytes;
        cache.insert(b"one", vec![2; 101], 0);
        assert_eq!(cache.stats().bytes, first + 100);
        cache.insert(b"two", vec![3], 0);
        cache.set_budget(first);
        assert_eq!(cache.get(b"one", 0), None);
        assert_eq!(cache.get(b"two", 0), Some(&vec![3]));
        // An oversized key or value leaves other entries in place.
        cache.insert(&vec![0; first], vec![0], 0);
        cache.insert(b"big", vec![0; first], 0);
        assert_eq!(cache.stats().entries, 1);
        assert_eq!(cache.stats().bytes, first);
        cache.forget_scope(b"t");
        assert_eq!(cache.stats().bytes, 0);
        cache.insert(b"two", vec![3], 0);
        cache.insert(b"two", vec![0; first], 0);
        assert!(cache.is_empty());
        assert_eq!(cache.stats().bytes, 0);
    }

    #[test]
    fn unscoped_dedup_evicts_oldest() {
        let mut dedup = UnscopedDedup::new(2);
        assert!(dedup.is_empty());
        dedup.insert(b"a", b"1".to_vec(), 0);
        dedup.insert(b"b", b"2".to_vec(), 0);
        assert_eq!(dedup.len(), 2);
        dedup.insert(b"c", b"3".to_vec(), 0);
        assert_eq!(dedup.len(), 2);
        assert_eq!(dedup.get(b"a", 0), None);
        assert_eq!(dedup.get(b"c", 0), Some(&b"3".to_vec()));
        // Refreshing keeps the slot but updates the result.
        dedup.insert(b"b", b"9".to_vec(), 0);
        assert_eq!(dedup.get(b"b", 0), Some(&b"9".to_vec()));
        // Zero capacity retains nothing.
        let mut none = UnscopedDedup::new(0);
        none.insert(b"a", b"1".to_vec(), 0);
        assert!(none.is_empty());
        // Entries miss past their horizon, and removal prunes slots.
        dedup.insert(b"e", b"4".to_vec(), 100);
        assert_eq!(dedup.get(b"e", 99), Some(&b"4".to_vec()));
        assert_eq!(dedup.get(b"e", 100), None);
        dedup.remove(b"e");
        assert_eq!(dedup.get(b"e", 0), None);
        dedup.remove(b"missing");
    }
}
