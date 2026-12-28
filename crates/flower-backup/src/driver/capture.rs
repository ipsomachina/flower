//! Group components of a distributed cut. Every immutable reference binds
//! the plaintext digest. Resealing can change the ciphertext and its length.
//! The caller certifies a vector of group positions before publication.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::path::Path;
use std::sync::Arc;

use flower_cluster::group::GroupId;
use flower_cluster::statemachine::{CLUSTER_DB, StateMachine};
use flower_engine::catalog::Catalog;
use flower_engine::engine::Engine;
use flower_engine::storage::keys::{decode_record_suffix, encode_db};
use flower_engine::storage::{GroupStore, ReadTxn, SnapshotTable};
use flower_engine::txn::is_recovery_row;
use futures::{StreamExt, TryStreamExt, stream};
use object_store::{ObjectStoreExt, PutMode, path::Path as ObjPath};
use openraft::EntryPayload;
use serde::{Deserialize, Serialize};

use super::{Driver, Span, encode_json, now_ms};
use crate::error::BackupError;
use crate::key_use::Publication;
use crate::manifest::{
    BackupManifest, LogSegment, MANIFEST_VERSION, SEGMENT_VERSION, SegmentEntry,
};
use crate::object::{ZSTD_LEVEL, new_id, object_name};
use flower_crypto::hash::sha256;

/// Every object in this namespace is a sealed stream. Historical retention
/// and orphan collection have independent namespaces.
pub const RECOVERY_PREFIX: &str = "flower-recovery/v1";
/// Temporary staging metadata used by the intergroup finalizer to check a
/// participant receipt against its actual selected prefix. Removed before
/// the replacement group begins its new history.
pub const RESTORE_THROUGH: &[u8] = b"restore_through_v1";
const VERSION: u32 = 1;
// Wire 10 can share the storage contract and the numeric probe with wire 11
// yet interpret literal JSON keys differently during replay. Gate the base
// in both directions. The segment envelope and archive records stay at v1.
const BASE_VERSION: u32 = 2;
const CONTROL_PAGE_ROWS: usize = 32;
const SEGMENT_INDEXES: u64 = 32;
/// Maximum number of Raft positions one admin archive request can cover.
/// Catch up across larger gaps by requesting successive bounded ranges.
pub const MAX_RANGE_INDEXES: u64 = 8192;

/// Observe an accepted applying batch during offline replay. The read transaction
/// is pinned immediately before this Raft entry; each item has its native verdict.
pub type RecoveryBatchObserver<'a> = dyn FnMut(
        u64,
        &ReadTxn,
        &[flower_engine::batch::BatchItem],
        &[flower_engine::batch::Applied],
    ) -> Result<(), BackupError>
    + Send
    + 'a;

/// One linearizable observation, including the actual applied membership.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryProbe {
    /// Logical group identity, including its creation UID.
    pub group: GroupId,
    /// Source Raft history.
    pub incarnation: u64,
    /// Last applied log index, including blank and membership entries.
    pub index: u64,
    /// Voters in the single stable membership.
    pub voters: Vec<u64>,
    /// Non-voting replicas at this position.
    pub learners: Vec<u64>,
    /// Root topology from this same pinned read.
    pub catalog: Option<Catalog>,
}

/// Sealed distributed base.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryBase {
    /// Exact position and identity of the pinned view.
    pub probe: RecoveryProbe,
    /// Wall time waiting to acquire the source engine mutex, nanoseconds.
    #[serde(default)]
    pub pin_wait_ns: u64,
    /// Wall time from acquiring the mutex through dropping it after the
    /// read view is pinned, nanoseconds. Transfer happens after this window.
    #[serde(default)]
    pub pin_hold_ns: u64,
    /// Name of the immutable sealed manifest.
    pub manifest: String,
    /// SHA-256 of the plaintext manifest.
    pub sha256: [u8; 32],
}

/// An inclusive slice of one group's archive after a previous observation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecoveryRange {
    /// Expected group, checked against the member receiving the request.
    pub group: GroupId,
    /// Expected source history.
    pub incarnation: u64,
    /// Exclusive lower bound.
    pub after: u64,
    /// Inclusive upper bound.
    pub through: u64,
}

/// Exclusive monotonic wall-time measurements for materializing one group.
/// Cross-group finalization and replacement bootstrap occur in the caller.
#[derive(Debug, Default, Clone, Copy, Serialize, Deserialize)]
pub struct RecoveryTimings {
    /// Manifest, control and segment validation plus range and path checks.
    pub validation_ns: u64,
    /// Object reads, including streaming authentication, decompression,
    /// content hashing and temporary spooling of database views.
    pub download_ns: u64,
    /// Application of archived Raft entries to the staging engine.
    pub replay_ns: u64,
    /// Installing views, reloading Wasm, control writes, closing, linking,
    /// syncing and cleaning the private staging directory.
    pub install_ns: u64,
}

/// Immutable reference to committed data and the covered blank positions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoverySegment {
    /// Source group.
    pub group: GroupId,
    /// Source history.
    pub incarnation: u64,
    /// Inclusive first index.
    pub first: u64,
    /// Inclusive last index.
    pub last: u64,
    /// Log positions of membership changes in this same span.
    pub membership: Vec<u64>,
    /// Sealed object name.
    pub object: String,
    /// SHA-256 of the plaintext envelope, including its group and history.
    pub sha256: [u8; 32],
}

#[derive(Serialize, Deserialize)]
struct ControlPage {
    compressed_len: u64,
    object: String,
    sha256: [u8; 32],
}

#[derive(Serialize, Deserialize)]
struct GroupManifest {
    version: u32,
    // These images include internal transaction state and can replay entries.
    // Only the ordinary, per-group full backups support offline upgrades.
    #[serde(default)]
    storage_contract: String,
    #[serde(default)]
    index_number: String,
    probe: RecoveryProbe,
    views: BackupManifest,
    controls: Vec<ControlPage>,
}

// Earlier state-17 builds depended on Cargo feature unification for
// correctly rounded floats. Match the archive's actual index encoding
// even when both builds advertise the same storage contract.
fn index_number() -> Result<String, BackupError> {
    let encoded =
        flower_engine::json::canonicalize(b"1.9999999999999998").map_err(BackupError::engine)?;
    String::from_utf8(encoded).map_err(|error| format(error.to_string()))
}

#[derive(Serialize, Deserialize)]
struct Segment {
    version: u32,
    group: GroupId,
    incarnation: u64,
    membership: Vec<u64>,
    segment: LogSegment,
}

fn valid_segment(segment: &LogSegment, first: u64, last: u64) -> bool {
    segment.version == SEGMENT_VERSION
        && segment.first_index == first
        && segment.last_index == last
        && first <= last
        && segment
            .entries
            .iter()
            .all(|e| (first..=last).contains(&e.index) && e.proposed_ms == e.write.proposed_ms())
        && segment
            .entries
            .windows(2)
            .all(|pair| pair[0].index < pair[1].index)
}

fn valid_membership(membership: &[u64], segment: &LogSegment) -> bool {
    membership
        .iter()
        .all(|index| (segment.first_index..=segment.last_index).contains(index))
        && membership.windows(2).all(|pair| pair[0] < pair[1])
        && membership.iter().all(|index| {
            segment
                .entries
                .binary_search_by_key(index, |e| e.index)
                .is_err()
        })
}

impl Segment {
    fn from_entries(
        group: &GroupId,
        incarnation: u64,
        first: u64,
        last: u64,
        entries: Vec<openraft::Entry<flower_cluster::types::TypeConfig>>,
    ) -> Self {
        let membership: Vec<_> = entries
            .iter()
            .filter(|e| matches!(e.payload, EntryPayload::Membership(_)))
            .map(|e| e.log_id.index)
            .collect();
        let entries = entries
            .into_iter()
            .filter_map(|entry| match entry.payload {
                EntryPayload::Normal(write) => Some(SegmentEntry {
                    index: entry.log_id.index,
                    proposed_ms: write.proposed_ms(),
                    write,
                }),
                EntryPayload::Blank | EntryPayload::Membership(_) => None,
            })
            .collect();
        let segment = LogSegment {
            version: SEGMENT_VERSION,
            first_index: first,
            last_index: last,
            entries,
        };
        Self {
            version: VERSION,
            group: group.clone(),
            incarnation,
            membership,
            segment,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct SourceHistory {
    version: u32,
    group: GroupId,
    incarnation: u64,
    membership: Vec<u64>,
}

/// A v2 archive remains readable by historical PITR. A source opting in
/// also signs the identity that originally occurred only in its object path.
#[derive(Serialize, Deserialize)]
struct BoundSegment<'a> {
    #[serde(flatten)]
    segment: Cow<'a, LogSegment>,
    recovery: Option<SourceHistory>,
}

pub(super) fn encode_bound_segment(
    segment: &LogSegment,
    group: &GroupId,
    incarnation: u64,
    membership: Vec<u64>,
) -> Result<Vec<u8>, BackupError> {
    encode_json(&BoundSegment {
        segment: Cow::Borrowed(segment),
        recovery: Some(SourceHistory {
            version: VERSION,
            group: group.clone(),
            incarnation,
            membership,
        }),
    })
}

fn format(error: impl ToString) -> BackupError {
    BackupError::Format(error.to_string())
}

fn refused(reason: impl Into<String>) -> BackupError {
    BackupError::Refused(reason.into())
}

fn probe(group: &GroupId, read: &ReadTxn) -> Result<RecoveryProbe, BackupError> {
    let membership = StateMachine::membership_in(read).map_err(BackupError::engine)?;
    let config = membership.membership();
    if config.get_joint_config().len() != 1 {
        return Err(refused(format!(
            "{group}: waiting for a stable, founded membership"
        )));
    }
    let incarnation = StateMachine::incarnation_in(read).map_err(BackupError::engine)?;
    let applied = StateMachine::group_applied_in(read).map_err(BackupError::engine)?;
    let applied = applied.ok_or_else(|| refused(format!("{group}: no applied log")))?;
    if incarnation == 0 {
        return Err(refused(format!("{group}: history not established")));
    }
    Ok(RecoveryProbe {
        group: group.clone(),
        incarnation,
        index: applied.index,
        voters: config.voter_ids().collect(),
        learners: config.learner_ids().collect(),
        catalog: group
            .is_root()
            .then(|| Catalog::read(read))
            .transpose()
            .map_err(BackupError::engine)?,
    })
}

impl Driver {
    /// Bind segments the continuous archive produces to the source group.
    /// A collector catching up after log compaction can authenticate them.
    pub fn with_recovery_group(mut self, group: GroupId) -> Self {
        self.recovery_group = Some(group);
        self
    }

    /// Check that the selected driver still belongs to this open replica.
    /// A group name may have been retired and reused.
    pub fn captures_replica(
        &self,
        group: &GroupId,
        engine: &Arc<tokio::sync::Mutex<Engine>>,
    ) -> bool {
        self.recovery_group.as_ref() == Some(group)
            && self
                .engine
                .as_ref()
                .is_some_and(|own| Arc::ptr_eq(own, engine))
    }

    async fn pin_recovery_read(&self, group: &GroupId) -> Result<(ReadTxn, u64, u64), BackupError> {
        if self
            .recovery_group
            .as_ref()
            .is_some_and(|source| source != group)
        {
            return Err(refused(format!(
                "{group}: driver belongs to another group UID"
            )));
        }
        let engine = self
            .engine
            .as_ref()
            .ok_or_else(|| refused("offline driver cannot capture"))?;
        let start = std::time::Instant::now();
        let engine = engine.lock().await;
        let acquired = std::time::Instant::now();
        let read = engine.store().begin_read().map_err(BackupError::engine)?;
        drop(engine);
        let held = acquired.elapsed();
        let ns = |d: std::time::Duration| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX);
        Ok((read, ns(acquired - start), ns(held)))
    }

    /// Probe after the caller fences this group's leader. This also proves
    /// progress for groups with no new proposals.
    pub async fn recovery_probe(&self, group: &GroupId) -> Result<RecoveryProbe, BackupError> {
        probe(group, &self.pin_recovery_read(group).await?.0)
    }

    /// Capture the Raft prefix and membership, database snapshots, and
    /// durable 2PC records from one read. Applying continues during transfer.
    pub async fn capture_recovery_base(
        &self,
        group: &GroupId,
    ) -> Result<RecoveryBase, BackupError> {
        let (read, pin_wait_ns, pin_hold_ns) = self.pin_recovery_read(group).await?;
        let probe = probe(group, &read)?;
        let dbs = StateMachine::replicated_databases_in(&read).map_err(BackupError::engine)?;
        let expiry_clock = StateMachine::expiry_clock_in(&read).map_err(BackupError::engine)?;
        let head = StateMachine::head_in(&read).map_err(BackupError::engine)?;
        let mut publication = self.publication();
        let controls = self.upload_controls(&read, &mut publication).await?;
        let (objects, _, _) = self
            .upload_views(
                read,
                dbs,
                &format!("{RECOVERY_PREFIX}/view"),
                &mut publication,
            )
            .await?;
        let views = BackupManifest {
            version: MANIFEST_VERSION,
            value_format: Some(flower_cluster::compat::compatibility().value_format),
            backup_id: new_id(),
            created_ms: now_ms(),
            covered_index: probe.index,
            expiry_clock,
            incarnation: probe.incarnation,
            head: Some(head),
            sync_v2: !self
                .logs
                .as_ref()
                .ok_or_else(|| refused("offline driver cannot capture"))?
                .needs_sync_upgrade()
                .map_err(|error| BackupError::Store(error.to_string()))?,
            supersedes: None,
            objects,
        };
        let bytes = encode_json(&GroupManifest {
            version: BASE_VERSION,
            storage_contract: flower_cluster::compat::storage_contract().into(),
            index_number: index_number()?,
            probe: probe.clone(),
            views,
            controls,
        })?;
        let manifest = format!("{RECOVERY_PREFIX}/base/{}", new_id());
        self.put_sealed(&manifest, &bytes, &mut publication).await?;
        publication.finish().await;
        Ok(RecoveryBase {
            probe,
            pin_wait_ns,
            pin_hold_ns,
            manifest,
            sha256: sha256(&bytes),
        })
    }

    async fn upload_controls(
        &self,
        read: &ReadTxn,
        publication: &mut Publication<'_>,
    ) -> Result<Vec<ControlPage>, BackupError> {
        let scope = encode_db(CLUSTER_DB).map_err(BackupError::engine)?;
        let mut after = None;
        let mut pages = Vec::new();
        loop {
            let rows = read
                .scan_db_raw_page(
                    SnapshotTable::Meta,
                    CLUSTER_DB,
                    after.as_deref(),
                    CONTROL_PAGE_ROWS,
                )
                .map_err(BackupError::engine)?;
            let Some((last, _)) = rows.last() else { break };
            after = Some(last.clone());
            let mut selected = Vec::new();
            for (key, value) in rows {
                let name = decode_record_suffix(&key, scope.len()).map_err(BackupError::engine)?;
                if is_recovery_row(&name) {
                    selected.push((name, value));
                }
            }
            if !selected.is_empty() {
                let bytes = encode_json(&selected)?;
                let object = format!("{RECOVERY_PREFIX}/control/{}", new_id());
                let stored = self.put_object(&object, true, &bytes, publication).await?;
                pages.push(ControlPage {
                    compressed_len: stored.sealed_input,
                    object,
                    sha256: sha256(&bytes),
                });
            }
        }
        Ok(pages)
    }

    /// Seal a dense interval read from the member's retained applied log.
    /// Membership and blanks occupy positions even without data writes. A
    /// hole never silently advances the upper bound. An already sealed span
    /// can be reused after its source index has been purged.
    pub async fn capture_recovery_range(
        &self,
        group: &GroupId,
        range: &RecoveryRange,
    ) -> Result<Vec<RecoverySegment>, BackupError> {
        let length = range
            .through
            .checked_sub(range.after)
            .ok_or_else(|| refused("reversed capture range"))?;
        if length > MAX_RANGE_INDEXES {
            return Err(refused(format!(
                "{group}: one request covers at most {MAX_RANGE_INDEXES} Raft positions"
            )));
        }
        let observed = self.recovery_probe(group).await?;
        if group != &range.group
            || observed.incarnation != range.incarnation
            || range.through > observed.index
        {
            return Err(refused(format!(
                "{group}: range outside the applied history"
            )));
        }
        let logs = self
            .logs
            .as_ref()
            .ok_or_else(|| refused("missing source log"))?;
        let history = format!("{RECOVERY_PREFIX}/segment/{:016x}", range.incarnation);
        let mut after = range.after;
        let mut publication = self.publication();
        let mut refs = Vec::new();
        while after < range.through {
            let first = after + 1;
            let last = after.saturating_add(SEGMENT_INDEXES).min(range.through);
            let end = last
                .checked_add(1)
                .ok_or_else(|| refused("log position overflow"))?;
            let span = format!("{first:020}-{last:020}");
            let family = format!("{history}/content/{span}");
            let entries = logs
                .read_retained(first, end)
                .map_err(|e| BackupError::Store(e.to_string()))?;
            let dense = entries.len() as u64 == last - first + 1
                && entries
                    .iter()
                    .zip(first..=last)
                    .all(|(entry, index)| entry.log_id.index == index);
            let cached = if dense {
                None
            } else {
                self.cached_recovery_segment(&family, &format!("{history}/{span}"))
                    .await?
            };
            let (cached_name, bytes, envelope) = if let Some((name, bytes)) = cached {
                let envelope = serde_json::from_slice(&bytes).map_err(format)?;
                (Some(name), bytes, envelope)
            } else {
                let envelope = if dense {
                    Segment::from_entries(group, range.incarnation, first, last, entries)
                } else {
                    self.complete_recovery_segment(group, range.incarnation, first, last, entries)
                        .await?
                };
                let bytes = encode_json(&envelope)?;
                (None, bytes, envelope)
            };
            let digest = sha256(&bytes);
            let content_name = format!("{family}/{}", flower_engine::hex::encode(&digest));
            let new_object = cached_name.is_none();
            if let Some(name) = &cached_name
                && name.starts_with(&family)
                && *name != content_name
            {
                return Err(format(format!(
                    "{group}: recovery content digest mismatch for {name}"
                )));
            }
            let object = cached_name.unwrap_or(content_name);
            let reference = RecoverySegment {
                group: group.clone(),
                incarnation: range.incarnation,
                first,
                last,
                membership: envelope.membership.clone(),
                object,
                sha256: digest,
            };
            Self::validate_recovery_segment(&reference, envelope)?;
            if new_object {
                self.store_recovery_segment(&reference, &bytes, &mut publication)
                    .await?;
            }
            refs.push(reference);
            after = last;
        }
        publication.finish().await;
        Ok(refs)
    }

    /// Repeated captures of identical Raft entries must retain the original
    /// object version, including when two collectors upload at the same time.
    async fn store_recovery_segment(
        &self,
        reference: &RecoverySegment,
        bytes: &[u8],
        publication: &mut Publication<'_>,
    ) -> Result<(), BackupError> {
        let path = ObjPath::from(reference.object.as_str());
        // Avoid another upload if an earlier attempt lost its response.
        match self.store.head(&path).await {
            Ok(_) => return self.read_recovery_segment(reference).await.map(|_| ()),
            Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(super::store_error(error).component(&reference.object)),
        }
        let created = if bytes.len() <= self.part_bytes {
            let compressed =
                zstd::stream::encode_all(bytes, ZSTD_LEVEL).map_err(super::io_error)?;
            let version = publication.version().await?;
            let mut sealer = self
                .key
                .sealer_for(version, crate::object::FRAME_LEN)
                .map_err(BackupError::Crypto)?;
            sealer.write(&compressed).map_err(BackupError::Crypto)?;
            let sealed = sealer.finish().map_err(BackupError::Crypto)?;
            self.store
                .put_opts(&path, sealed.into(), PutMode::Create.into())
                .await
                .map(|_| ())
        } else {
            // Multipart completion has no portable create-only option. Seal
            // and stream to a unique staging key, then publish by conditional
            // copy. Historical orphan GC handles a crash before cleanup.
            let temp = object_name("obj");
            self.put_object(&temp, true, bytes, publication).await?;
            let copied = self
                .store
                .copy_if_not_exists(&ObjPath::from(temp.as_str()), &path)
                .await;
            if let Err(error) = self.delete(&temp).await {
                tracing::warn!(object = %temp, %error, "recovery staging object awaits orphan collection");
            }
            copied
        };
        match created {
            Ok(()) => Ok(()),
            Err(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. },
            ) => self.read_recovery_segment(reference).await.map(|_| ()),
            Err(error) => Err(super::store_error(error).component(&reference.object)),
        }
    }

    /// Reuse an already durable segment after Raft releases the interval.
    /// More than one plaintext for the same history span requires an exact
    /// existing plan or a fresh base. Legacy unqualified names stay readable.
    async fn cached_recovery_segment(
        &self,
        family: &str,
        legacy: &str,
    ) -> Result<Option<(String, Vec<u8>)>, BackupError> {
        let objects = self.list(family).await?;
        let name = match objects.as_slice() {
            [] => legacy,
            [name] => name,
            _ => {
                return Err(refused(format!(
                    "multiple stored candidates for {family}; create a new base"
                )));
            }
        };
        match self.get_object(name, true).await {
            Ok(bytes) => Ok(Some((name.to_owned(), bytes))),
            Err(BackupError::NotFound(_)) if objects.is_empty() => Ok(None),
            Err(error) => Err(error.component(name)),
        }
    }

    /// Fill only the holes that Raft no longer retains. The archiver can
    /// already hold the purged prefix while the live log holds a newer tail.
    async fn complete_recovery_segment(
        &self,
        group: &GroupId,
        incarnation: u64,
        first: u64,
        last: u64,
        retained: Vec<openraft::Entry<flower_cluster::types::TypeConfig>>,
    ) -> Result<Segment, BackupError> {
        let mut next = first;
        let mut holes = Vec::new();
        for entry in &retained {
            let index = entry.log_id.index;
            if index < next || index > last {
                return Err(format(format!(
                    "{group}: invalid retained log index {index}"
                )));
            }
            if next < index {
                holes.push((next, index - 1));
            }
            // The caller checked the exclusive upper bound before reading Raft.
            next = index + 1;
        }
        if next <= last {
            holes.push((next, last));
        }
        let mut out = Segment::from_entries(group, incarnation, first, last, retained);
        for (start, end) in holes {
            let archived = self
                .recovery_slice_from_archive(group, incarnation, start, end)
                .await?;
            out.membership.extend(archived.membership);
            out.segment.entries.extend(archived.segment.entries);
        }
        out.membership.sort_unstable();
        out.segment.entries.sort_unstable_by_key(|e| e.index);
        Ok(out)
    }

    async fn archived_segment(
        &self,
        span: &Span,
        incarnation: u64,
    ) -> Result<BoundSegment<'static>, BackupError> {
        let bytes = self.get_object(&span.name, true).await?;
        let archived: BoundSegment = serde_json::from_slice(&bytes).map_err(format)?;
        if !valid_segment(&archived.segment, span.first, span.last)
            || archived.recovery.as_ref().is_some_and(|source| {
                source.version != VERSION
                    || source.incarnation != incarnation
                    || !valid_membership(&source.membership, &archived.segment)
            })
        {
            return Err(format(format!("substituted archive {}", span.name)));
        }
        Ok(archived)
    }

    pub(super) async fn archive_scope(
        &self,
        span: &Span,
        incarnation: u64,
    ) -> Result<Option<GroupId>, BackupError> {
        Ok(self
            .archived_segment(span, incarnation)
            .await?
            .recovery
            .map(|s| s.group))
    }

    async fn recovery_slice_from_archive(
        &self,
        group: &GroupId,
        incarnation: u64,
        first: u64,
        last: u64,
    ) -> Result<Segment, BackupError> {
        let mut spans = self
            .segment_spans(incarnation)
            .await?
            .into_iter()
            .peekable();
        let mut candidates = BinaryHeap::new();
        let mut unavailable: Option<(u64, BackupError)> = None;
        let mut segment = LogSegment {
            version: SEGMENT_VERSION,
            first_index: first,
            last_index: last,
            entries: vec![],
        };
        let mut membership = vec![];
        let mut next = first;
        while next <= last {
            while let Some(span) = spans.next_if(|s| s.first <= next) {
                if span.last >= next {
                    candidates.push((span.last, span));
                }
            }
            let Some((_, span)) = candidates.pop().filter(|(end, _)| *end >= next) else {
                if let Some((end, error)) = unavailable
                    && end >= next
                {
                    return Err(error);
                }
                return Err(refused(format!(
                    "{group}: no source log or archive for {next}..={last}"
                )));
            };
            let candidate = self
                .archived_segment(&span, incarnation)
                .await
                .and_then(|archive| {
                    let source = archive.recovery.ok_or_else(|| {
                        refused(format!(
                            "{group}: archive {} predates authenticated recovery history",
                            span.name
                        ))
                    })?;
                    if source.group != *group {
                        return Err(format(format!(
                            "{group}: substituted archive {}",
                            span.name
                        )));
                    }
                    Ok((source, archive.segment))
                });
            let (source, archived) = match candidate {
                Ok(pair) => pair,
                Err(error) => {
                    if unavailable.as_ref().is_none_or(|(end, _)| *end < span.last) {
                        unavailable = Some((span.last, error.component(&span.name)));
                    }
                    continue;
                }
            };
            let end = last.min(span.last);
            let take = |index: u64| (next..=end).contains(&index);
            membership.extend(source.membership.into_iter().filter(|index| take(*index)));
            segment.entries.extend(
                archived
                    .into_owned()
                    .entries
                    .into_iter()
                    .filter(|e| take(e.index)),
            );
            if end == last {
                break;
            }
            next = end + 1;
        }
        Ok(Segment {
            version: VERSION,
            group: group.clone(),
            incarnation,
            membership,
            segment,
        })
    }

    fn decode_recovery_segment(
        reference: &RecoverySegment,
        bytes: &[u8],
    ) -> Result<LogSegment, BackupError> {
        if sha256(bytes) != reference.sha256 {
            return Err(format(format!(
                "invalid recovery segment {}",
                reference.object
            )));
        }
        let envelope: Segment = serde_json::from_slice(bytes).map_err(format)?;
        Self::validate_recovery_segment(reference, envelope)
    }

    fn validate_recovery_segment(
        reference: &RecoverySegment,
        envelope: Segment,
    ) -> Result<LogSegment, BackupError> {
        let segment = envelope.segment;
        if envelope.version != VERSION
            || envelope.group != reference.group
            || envelope.incarnation != reference.incarnation
            || envelope.membership != reference.membership
            || !valid_segment(&segment, reference.first, reference.last)
            || !valid_membership(&envelope.membership, &segment)
        {
            return Err(format(format!(
                "invalid recovery segment {}",
                reference.object
            )));
        }
        Ok(segment)
    }

    /// Read and authenticate one exact segment from storage.
    pub async fn read_recovery_segment(
        &self,
        reference: &RecoverySegment,
    ) -> Result<LogSegment, BackupError> {
        let bytes = self
            .get_object(&reference.object, true)
            .await
            .map_err(|e| e.component(&reference.object))?;
        Self::decode_recovery_segment(reference, &bytes)
    }

    fn decode_recovery_base(
        base: &RecoveryBase,
        bytes: &[u8],
    ) -> Result<GroupManifest, BackupError> {
        let image: GroupManifest = serde_json::from_slice(bytes).map_err(format)?;
        if sha256(bytes) != base.sha256
            || image.probe != base.probe
            || image.views.version != MANIFEST_VERSION
            || image.views.covered_index != base.probe.index
            || image.views.incarnation != base.probe.incarnation
            || image.views.head.is_none()
            || image.views.objects.iter().any(|o| o.db == CLUSTER_DB)
        {
            return Err(format(format!("invalid recovery base {}", base.manifest)));
        }
        if image.version != BASE_VERSION {
            return Err(refused(format!(
                "recovery base {} for group {} has version {}, expected coordinated base version {BASE_VERSION}. Recover older archives with their source build and start a fresh generation after upgrading",
                base.manifest, base.probe.group, image.version,
            )));
        }
        let contract = flower_cluster::compat::storage_contract();
        if image.storage_contract != contract {
            return Err(refused(format!(
                "recovery base {} for group {} requires storage contract {:?}, local contract is {contract}",
                base.manifest, base.probe.group, image.storage_contract,
            )));
        }
        if image.index_number != index_number()? {
            return Err(refused(format!(
                "recovery base {} for group {} requires a matching numeric index decoder",
                base.manifest, base.probe.group,
            )));
        }
        let local = flower_cluster::compat::compatibility().value_format;
        if let Some(source) = image.views.value_format
            && source != local
        {
            return Err(refused(format!(
                "recovery base {} for group {} uses value format {source}, local format is {local}",
                base.manifest, base.probe.group
            )));
        }
        Ok(image)
    }

    /// Reopen the authenticated manifest and HEAD every exact component.
    /// A caller may reuse a previous full verification only while all of the
    /// fingerprints stay unchanged. A fingerprint is store metadata, never a
    /// substitute for the initial authentication or the final replay.
    pub async fn recovery_fingerprints(
        &self,
        base: &RecoveryBase,
        segments: &[RecoverySegment],
    ) -> Result<BTreeMap<String, String>, BackupError> {
        let bytes = self
            .get_sealed(&base.manifest)
            .await
            .map_err(|error| error.component(&base.manifest))?;
        let image = Self::decode_recovery_base(base, &bytes)?;
        let names: BTreeSet<_> = std::iter::once(base.manifest.clone())
            .chain(image.views.objects.into_iter().map(|view| view.name))
            .chain(image.controls.into_iter().map(|page| page.object))
            .chain(segments.iter().map(|segment| segment.object.clone()))
            .collect();
        stream::iter(names)
            .map(|name| async move {
                let path = ObjPath::from(name.as_str());
                let meta = self.store.head(&path).await
                    .map_err(|error| super::store_error(error).component(&name))?;
                let version = meta.version.as_deref().filter(|v| !v.is_empty() && *v != "null");
                let etag = meta.e_tag.as_deref().filter(|v| !v.is_empty() && !v.starts_with("W/"));
                if meta.location != path || (version.is_none() && etag.is_none()) {
                    return Err(refused(format!("{name}: store returned no reliable object identity; full verification required")));
                }
                let identity = serde_json::to_string(&(
                    meta.size, version, etag, meta.last_modified.timestamp(),
                    meta.last_modified.timestamp_subsec_nanos()
                )).map_err(format)?;
                Ok((name, identity))
            })
            .buffer_unordered(8)
            .try_collect().await
    }

    /// Check the sealed manifest, the key headers, and exact stored sizes of
    /// every required view and control page. Full restore additionally opens
    /// all frames, hashes the uncompressed payloads and executes the replay.
    pub async fn verify_recovery_base(&self, base: &RecoveryBase) -> Result<(), BackupError> {
        let bytes = self
            .get_sealed(&base.manifest)
            .await
            .map_err(|e| e.component(&base.manifest))?;
        let image = Self::decode_recovery_base(base, &bytes)?;
        let components = image
            .views
            .objects
            .iter()
            .map(|view| (&view.name, view.compressed_len))
            .chain(
                image
                    .controls
                    .iter()
                    .map(|page| (&page.object, page.compressed_len)),
            );
        for (name, compressed) in components {
            let path = ObjPath::from(name.as_str());
            let meta = self
                .store
                .head(&path)
                .await
                .map_err(|error| super::store_error(error).component(name))?;
            let header = self
                .store
                .get_range(&path, 0..flower_crypto::aead::STREAM_HEADER_LEN as u64)
                .await
                .map_err(|error| super::store_error(error).component(name))?;
            let opener = self
                .key
                .opener(&header)
                .map_err(|error| BackupError::Crypto(error).component(name))?;
            if opener.sealed_len(compressed) != Some(meta.size) {
                return Err(format(format!("truncated or substituted component {name}")));
            }
        }
        Ok(())
    }

    /// Install a verified base and its exact prefix in an isolated empty
    /// staging directory. The caller finalizes 2PC across *all* groups, then
    /// resets the source history and positions before bootstrap. A caller
    /// retrying an interrupted install starts with a fresh staging directory.
    pub async fn restore_recovery_group(
        &self,
        path: &Path,
        base: &RecoveryBase,
        segments: &[RecoverySegment],
        through: u64,
    ) -> Result<(), BackupError> {
        self.restore_recovery_group_profiled(path, base, segments, through)
            .await
            .map(|_| ())
    }

    /// Materialize a group and report the time spent on each part.
    pub async fn restore_recovery_group_profiled(
        &self,
        path: &Path,
        base: &RecoveryBase,
        segments: &[RecoverySegment],
        through: u64,
    ) -> Result<RecoveryTimings, BackupError> {
        self.replay_recovery_group(path, base, segments, through, None)
            .await
    }

    /// Replay the same history as restore; optionally inspect applied batch
    /// outcomes in order. Stale batches produce no observer notification.
    pub async fn replay_recovery_group(
        &self,
        path: &Path,
        base: &RecoveryBase,
        segments: &[RecoverySegment],
        through: u64,
        mut observe: Option<&mut RecoveryBatchObserver<'_>>,
    ) -> Result<RecoveryTimings, BackupError> {
        let mut times = RecoveryTimings::default();
        let mut boundary = std::time::Instant::now();
        let mut lap = || {
            let now = std::time::Instant::now();
            let elapsed = now - boundary;
            boundary = now;
            u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX)
        };
        if path.try_exists().map_err(super::io_error)?
            || path
                .parent()
                .unwrap_or(Path::new("."))
                .join("raft.redb")
                .try_exists()
                .map_err(super::io_error)?
        {
            return Err(refused(
                "distributed restore requires a fresh staging directory",
            ));
        }
        times.validation_ns += lap();
        let bytes = self
            .get_sealed(&base.manifest)
            .await
            .map_err(|e| e.component(&base.manifest))?;
        times.download_ns += lap();
        let image = Self::decode_recovery_base(base, &bytes)?;
        let mut covered = base.probe.index;
        if through < covered {
            return Err(refused("target precedes the base"));
        }
        for r in segments {
            if covered >= through
                || r.group != base.probe.group
                || r.incarnation != base.probe.incarnation
                || covered.checked_add(1) != Some(r.first)
                || r.first > r.last
            {
                return Err(refused(format!("unexpected segment after index {covered}")));
            }
            covered = r.last;
        }
        if covered < through {
            return Err(refused(format!(
                "archive ends at {covered}, target {through}"
            )));
        }
        times.validation_ns += lap();
        let dir = path
            .parent()
            .filter(|dir| !dir.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let staging = tempfile::tempdir_in(dir).map_err(super::io_error)?;
        let staged = staging.path().join("group.redb");
        times.install_ns += lap();
        let mut views = Vec::with_capacity(image.views.objects.len());
        for object in &image.views.objects {
            views.push(
                self.download_view(staging.path(), object)
                    .await
                    .map_err(|e| e.component(&object.name))?,
            );
        }
        times.download_ns += lap();
        let store = GroupStore::create(&staged).map_err(BackupError::engine)?;
        let claimed = store
            .claim_contract(flower_cluster::compat::storage_contract())
            .map_err(BackupError::engine)?;
        flower_cluster::compat::check_store(&staged, claimed).map_err(BackupError::Refused)?;
        let dbs = Self::apply_views(&store, views, &image.views, true)?;
        let mut engine = Engine::new(store);
        for db in &dbs {
            engine.set_replicated(db);
            super::reload_modules(&self.build_runtime, &mut engine, db)?;
        }
        times.install_ns += lap();
        for page in image.controls {
            let bytes = self
                .get_object(&page.object, true)
                .await
                .map_err(|e| e.component(&page.object))?;
            times.download_ns += lap();
            if sha256(&bytes) != page.sha256 {
                return Err(format(format!("invalid control page {}", page.object)));
            }
            let rows: Vec<(Vec<u8>, Vec<u8>)> = serde_json::from_slice(&bytes).map_err(format)?;
            times.validation_ns += lap();
            let write = engine.store().begin_write().map_err(BackupError::engine)?;
            for (name, value) in rows {
                if !is_recovery_row(&name)
                    || write
                        .meta(CLUSTER_DB, &name)
                        .map_err(BackupError::engine)?
                        .is_some()
                {
                    return Err(format("unexpected or repeated recovery control row"));
                }
                write
                    .set_meta(CLUSTER_DB, &name, &value)
                    .map_err(BackupError::engine)?;
            }
            write.commit().map_err(BackupError::engine)?;
            times.install_ns += lap();
        }
        for r in segments {
            let bytes = self
                .get_object(&r.object, true)
                .await
                .map_err(|e| e.component(&r.object))?;
            times.download_ns += lap();
            let segment = Self::decode_recovery_segment(r, &bytes)?;
            times.validation_ns += lap();
            for entry in segment
                .entries
                .into_iter()
                .take_while(|e| e.index <= through)
            {
                let batch = match (&mut observe, &entry.write) {
                    (Some(observer), flower_cluster::types::ClusterWrite::Batch { items, .. }) => {
                        let before = engine.store().begin_read().map_err(BackupError::engine)?;
                        Some((observer, before, items))
                    }
                    _ => None,
                };
                let applied = Self::replay_entry(
                    &self.build_runtime,
                    &mut engine,
                    &entry.write,
                    entry.index,
                    entry.index,
                )?;
                if let (Some((observer, before, items)), Some(applied)) = (batch, applied) {
                    observer(entry.index, &before, items, &applied)?;
                }
            }
            times.replay_ns += lap();
        }
        let marker = engine.store().begin_write().map_err(BackupError::engine)?;
        marker
            .set_meta_u64(CLUSTER_DB, RESTORE_THROUGH, through)
            .map_err(BackupError::engine)?;
        marker.commit().map_err(BackupError::engine)?;
        drop(engine);
        std::fs::hard_link(&staged, path).map_err(super::io_error)?;
        #[cfg(unix)]
        std::fs::File::open(dir)
            .and_then(|file| file.sync_all())
            .map_err(super::io_error)?;
        drop(staging);
        times.install_ns += lap();
        Ok(times)
    }
}
