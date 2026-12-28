//! Sync-down serving: retained entries plus snapshots.
//!
//! Followers that purged and devices that fell behind catch up from
//! one API: entries since a position, or a snapshot when the window
//! is gone. Only applied (hence committed) entries ship, so a device
//! never applies a write a new leader could overwrite. Blanks and
//! membership entries never ship: they carry no
//! database effects, though the covered position still advances past
//! them.
//!
//! A replica consumes a batch in order: apply each patch at its index
//! through the engine's checked apply, activate each deployment
//! idempotently (skip when the active identity matches, otherwise
//! apply with the carried bindings), commit each module removal as
//! members do (a removed module's purge pages come as batch items),
//! then set its position to the batch's covered index. A snapshot
//! batch installs first: fence and install every database view,
//! reload each module's runtime from the installed code, set the
//! position past the snapshot, then resume syncing from there.
//!
//! Every batch carries the serving member's applied group incarnation.
//! Positions restart when a cluster is restored or re-bootstrapped, so
//! a replica remembers the incarnation it follows and refuses a batch
//! from another one instead of applying a different history's entries
//! at its old position.

use openraft::{EntryPayload, StorageIOError};

use crate::logstore::LogStore;
use crate::types::{ClusterWrite, NodeId};

/// Sync snapshot wire version, bumped on format changes.
pub use flower_protocol::SYNC_SNAPSHOT_VERSION;

/// Fencing metadata for one database snapshot.
pub use flower_engine::snapshot::SnapshotMeta as SyncDbMeta;

/// One replicated entry for a catching-up replica.
#[derive(Clone, Debug)]
pub struct SyncedEntry {
    /// Log index the write applied at.
    pub index: u64,
    /// The replicated write.
    pub write: ClusterWrite,
}

/// A full snapshot for a replica past the retained window.
#[derive(Clone, Debug)]
pub struct SyncSnapshot {
    /// Last log index the snapshot covers: the replica continues
    /// after this position once installed.
    pub last_index: u64,
    /// Compressed device snapshot bytes.
    pub bytes: Vec<u8>,
}

/// An open Raft file. Replacing the current snapshot leaves this view intact.
#[derive(Debug)]
pub struct DeviceImage {
    pub(crate) file: std::fs::File,
    pub(crate) meta: crate::logstore::RaftSnapshotMeta,
}

impl DeviceImage {
    /// Last log index covered by this image.
    pub fn last_index(&self) -> u64 {
        self.meta.last_log_id.map_or(0, |id| id.index)
    }

    /// Convert to a device image, preserving compressed Parquet frames.
    /// Discard any partial output if the source or sink fails.
    pub fn write_to(self, out: impl std::io::Write) -> std::io::Result<()> {
        crate::snapshot_file::device_image(self.file, &self.meta, out)
    }
}

/// A batch with the complete snapshot bytes, if present.
pub type SyncBatch = PreparedSync<SyncSnapshot>;

/// One sync batch: data entries plus the highest index covered.
#[derive(Clone, Debug)]
pub struct PreparedSync<S> {
    /// The position the batch continues from, echoed so a replica can
    /// check the batch starts exactly at its own position.
    pub since: u64,
    /// Data entries after `since`, in order.
    pub entries: Vec<SyncedEntry>,
    /// Highest log index this batch covers, including skipped
    /// blanks and membership entries: `(since, current]`
    /// is gapless.
    pub current: u64,
    /// Snapshot when the requested position fell out of the retained
    /// window; entries stay empty until the replica installs it.
    pub snapshot: Option<S>,
    /// The serving member's applied group incarnation, zero until the
    /// group establishes one. Read after the applied position bounding
    /// the batch, so it covers every entry the batch carries.
    pub incarnation: u64,
}

/// Former position cap. Sync now bounds work by decoded log bytes.
#[deprecated(note = "sync batches now use a decoded-byte budget")]
pub const MAX_SYNC_LIMIT: u64 = 4096;

/// Soft byte limit for decoded log entries. The last entry may exceed it.
pub const SYNC_BYTES: u64 = 16 << 20;

/// Serve up to `limit` entries after
/// `since`, stopping after the entry that reaches 16 MiB of decoded
/// log data. Never go past `applied`: only entries this member applied,
/// hence committed, ship, so a device never applies a write a new
/// leader could still overwrite. Purge point, snapshot and entries come
/// from one consistent read, and the covered range is checked gapless.
/// Positions below the purge point and position zero after a restore
/// fall back to the latest snapshot. A purged log without a stored
/// snapshot is a loud invariant violation.
/// The batch carries `incarnation`, the member's applied incarnation
/// read no earlier than `applied`.
pub fn serve_since(
    logs: &LogStore,
    since: u64,
    limit: u64,
    applied: u64,
    incarnation: u64,
) -> Result<SyncBatch, StorageIOError<NodeId>> {
    open_since(logs, since, limit, applied, incarnation)?.into_owned()
}

impl PreparedSync<DeviceImage> {
    pub(crate) fn into_owned(self) -> Result<SyncBatch, StorageIOError<NodeId>> {
        let snapshot = match self.snapshot {
            Some(image) => {
                let last_index = image.last_index();
                let mut bytes = Vec::new();
                image
                    .write_to(&mut bytes)
                    .map_err(|error| StorageIOError::read_snapshot(None, &error))?;
                Some(SyncSnapshot { last_index, bytes })
            }
            None => None,
        };
        Ok(SyncBatch {
            since: self.since,
            entries: self.entries,
            current: self.current,
            snapshot,
            incarnation: self.incarnation,
        })
    }
}

/// As [`serve_since`], leaving the optional snapshot open for streaming.
pub fn open_since(
    logs: &LogStore,
    since: u64,
    limit: u64,
    applied: u64,
    incarnation: u64,
) -> Result<PreparedSync<DeviceImage>, StorageIOError<NodeId>> {
    try_open_since(logs, since, limit, applied, incarnation, SYNC_BYTES)?
        .ok_or_else(|| invariant(format!("snapshot not ready at applied index {applied}")))
}

/// A pending install may already have published its file, or a fresh
/// history may still be snapshotting its restored base. Retry either.
pub(crate) fn try_open_since(
    logs: &LogStore,
    since: u64,
    limit: u64,
    applied: u64,
    incarnation: u64,
    budget: u64,
) -> Result<Option<PreparedSync<DeviceImage>>, StorageIOError<NodeId>> {
    let limit = limit.max(1);
    let last = applied.min(since.saturating_add(limit));
    let mut remaining = budget.max(1);
    let view = logs.open_sync_view(since, last, Some(&mut remaining))?;
    let purged = view.purged.map_or(0, |id| id.index);
    if view.restored || since < purged {
        if purged == 0
            && view
                .snapshot
                .as_ref()
                .is_none_or(|image| image.last_index() == 0)
        {
            return Ok(None);
        }
        let Some(stored) = view.snapshot else {
            return Err(invariant(format!(
                "log purged through {purged} but no snapshot is stored"
            )));
        };
        let last_index = stored.last_index();
        if last_index < purged {
            return Err(invariant(format!(
                "snapshot at {last_index} behind purge point {purged}"
            )));
        }
        if last_index > applied {
            return Ok(None);
        }
        return Ok(Some(PreparedSync {
            since,
            entries: Vec::new(),
            current: last_index,
            snapshot: Some(stored),
            incarnation,
        }));
    }
    let mut entries = Vec::new();
    let mut current = since;
    for entry in view.entries {
        if entry.log_id.index > last || entry.log_id.index != current + 1 {
            return Err(invariant(format!(
                "log gap after {current}: next retained entry is {}",
                entry.log_id.index
            )));
        }
        current = entry.log_id.index;
        // Key catalog changes stay on members: devices hold no wrapping
        // key and serve no catalog keys. They still see the entry,
        // emptied but naming its database, because it moves the group
        // head on every applier (a batch prepared before it is stale
        // there too) and drops that database's key readers.
        if let EntryPayload::Normal(write) = entry.payload {
            let write = match write {
                ClusterWrite::Keys {
                    db, proposed_ms, ..
                } => ClusterWrite::Keys {
                    db,
                    change: Vec::new(),
                    proposed_ms,
                },
                write => write,
            };
            entries.push(SyncedEntry {
                index: current,
                write,
            });
        }
    }
    // A short read is valid only when we deliberately stopped at the
    // byte limit. Every returned index was still checked above.
    if remaining != 0 && last > since && current != last {
        return Err(invariant(format!(
            "log ends at {current} but {last} is applied"
        )));
    }
    Ok(Some(PreparedSync {
        since,
        entries,
        current,
        snapshot: None,
        incarnation,
    }))
}

/// A sync-serving invariant violation, reported as a snapshot read
/// failure.
fn invariant(message: String) -> StorageIOError<NodeId> {
    StorageIOError::read_snapshot(None, &std::io::Error::other(message))
}
