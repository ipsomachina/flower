//! Sync-down replicas: pull batches from a server and apply
//! them to a local device engine. Positions persist in the local
//! `$sync` database; snapshots install wholesale while entries
//! apply in index order. Devices follow upstream positions
//! verbatim: nothing resets on this path.
//!
//! Crash safety. Adjacent patch entries can share a bounded transaction.
//! Their effects commit with the position of the last entry in the group,
//! along with the group head batches check exactly as the server
//! does (see [`flower_engine::batch`]); deployments activate idempotently by
//! code identity and advance the position right after; a module
//! removal commits in the transaction that advances the position, and
//! a removed module's purge pages arrive as batch items. A crash leaves
//! a durable prefix. On a malformed patch the valid prefix of the group
//! commits separately before the client reports the error. Batches are
//! checked before anything applies: entries must sit strictly after
//! the position, in increasing order, within the covered index.
//! After checking the entire stream, snapshot views commit with their
//! position or, on a runtime build failure, a list of databases to
//! reload. Recovery uses the installed rows. Position and journal
//! removal then commit together.
//!
//! History. Positions restart when the server's cluster is restored or
//! re-bootstrapped, so the replica records the group incarnation it
//! follows in `$sync` beside its position. A replica following none
//! adopts the server's with its first install or apply (when it cannot
//! hold another history yet: at position zero or from a snapshot), or
//! from the replicated incarnation entry itself, first wins as on the
//! server. From then on a batch from another incarnation is refused
//! with [`FlowerError::HistoryChanged`] before anything applies, and a
//! batch from a server that has not established one yet (a restored
//! cluster, until its leader proposes) applies nothing. A refused
//! replica must be rebuilt; nothing resyncs automatically.
//!
//! Expiry. Duplicate detection reads receipt expiry against the
//! server's replicated expiry clock, never a raw entry stamp: each
//! patch, deployment and incarnation entry advances the same
//! `$cluster` clock row the server advances, in the transaction that
//! applies it, and patches commit at the advanced clock. The replica
//! therefore reaches the server's duplicate verdicts even after a
//! leader's wall clock stepped back. Snapshots carry the server's
//! `$cluster` view, clock included.
//!
//! Intent receipts. An acknowledged intent keeps previewing until its
//! receipt arrives with the corresponding effects or a snapshot of the
//! same history covers the acknowledged revision and position. Session receipts can
//! settle a submitted call directly. Standalone f1 receipts require a
//! successful server acknowledgement, as do all guarded writes. Only the server can check
//! the original principal. A receipt that arrives first stops preview
//! and the device remembers the arrival even if retention collects it.
//! Retry a lost reply with the same request ID.

mod apply;
mod download;
mod install;
mod receipts;

use std::borrow::Borrow;
use std::io::{self, BufRead, Cursor, Seek};
use std::sync::Arc;
use std::time::Duration;

use flower_engine::batch::{BatchItem, Head, byte_string};
use flower_engine::engine::{Activation, Engine, PreparedReload};
use flower_engine::json::parse_value;
use flower_engine::replication::{self, CLUSTER_DB};
use flower_engine::runtime::Runtime;
use flower_engine::snapshot::transport::incremental;
use flower_engine::staging::{CODE_IDENTITY_PREFIX, code_identity_key};
use flower_engine::storage::{ReadTxn, WriteTxn};
use flower_sdk::Value;
use tokio::sync::{OwnedMutexGuard, watch};

use crate::error::{FlowerError, engine_err};
use crate::retry::{RetryPolicy, retry_delay};
use crate::transport::{Credentials, Transport};

/// Builds device runtimes from synced code. The module name keys
/// backends caching compiled code. Builders may consult an EngineReader.
/// They run synchronously, sometimes with a staged write open. Do not
/// wait for a write or for the device mutex from inside the callback.
pub type DeviceRuntimeBuilder =
    Arc<dyn Fn(&str, &[u8], &Value) -> Result<Box<dyn Runtime>, String> + Send + Sync>;

type ReadyModule = (PreparedReload, Box<dyn Runtime>);

// A builder can be temporarily unavailable even for a valid module.
// A malformed identity, missing artifact or storage failure must abort
// the transaction instead of leaving an unrecoverable reload marker.
enum ReloadError {
    Builder(String),
    Invalid(FlowerError),
}

impl From<FlowerError> for ReloadError {
    fn from(error: FlowerError) -> Self {
        Self::Invalid(error)
    }
}

impl From<ReloadError> for FlowerError {
    fn from(error: ReloadError) -> Self {
        match error {
            ReloadError::Builder(message) => Self::Engine(message),
            ReloadError::Invalid(error) => error,
        }
    }
}

/// Local sync-position database.
const SYNC_DB: &[u8] = b"$sync";
/// Sync-position meta row.
const SYNC_POS: &[u8] = b"pos";
/// Followed group incarnation meta row, zero until adopted.
const SYNC_INCARNATION: &[u8] = b"incarnation";
/// Default timeout for one sync pull, snapshots included.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);

pub type WireEntry = flower_protocol::SyncEntry<WireWrite>;

/// A replicated write on the wire, mirroring the server.
#[derive(serde::Deserialize, Clone, Debug)]
pub enum WireWrite {
    /// A mutation patch.
    Patch {
        /// Database identifier bytes.
        #[serde(with = "byte_string")]
        db: Vec<u8>,
        /// Encoded patch bytes.
        #[serde(with = "byte_string")]
        patch: Vec<u8>,
        /// Leader proposal stamp in ms.
        #[serde(default)]
        proposed_ms: u64,
    },
    /// An atomic multi-database transaction patch.
    MultiPatch {
        /// Encoded multi-patch bytes.
        #[serde(with = "byte_string")]
        patches: Vec<u8>,
        /// Leader proposal stamp in ms.
        #[serde(default)]
        proposed_ms: u64,
    },
    /// A staged deployment.
    Deploy {
        /// Database identifier bytes.
        #[serde(with = "byte_string")]
        db: Vec<u8>,
        /// Module name.
        module: String,
        /// Wasm bundle bytes.
        #[serde(with = "byte_string")]
        wasm: Vec<u8>,
        /// Canonical manifest JSON bytes.
        #[serde(with = "byte_string")]
        manifest: Vec<u8>,
        /// Target code identity.
        identity: [u8; 32],
        /// Authoritative intern bindings.
        bindings: Vec<(Vec<u8>, u32)>,
        /// Leader proposal stamp in ms.
        #[serde(default)]
        proposed_ms: u64,
    },
    /// A module's removal from one database, applied as members apply
    /// it; with `purge`, its data goes through later batches' purge
    /// pages.
    Remove {
        /// Database identifier bytes.
        #[serde(with = "byte_string")]
        db: Vec<u8>,
        /// Module name.
        module: String,
        /// Whether its data purges too.
        purge: bool,
        /// Leader proposal stamp in ms.
        #[serde(default)]
        proposed_ms: u64,
    },
    /// The group's history incarnation; the first applied one wins.
    Incarnation {
        /// Proposed incarnation, never zero.
        incarnation: u64,
        /// Leader proposal stamp in ms.
        #[serde(default)]
        proposed_ms: u64,
    },
    /// A group of writes the leader's writer committed as one entry:
    /// they apply in order only directly after the data entry `follows`
    /// names (see [`flower_engine::batch`]).
    Batch {
        /// The writes, in order.
        items: Vec<BatchItem>,
        /// The data entry the batch was prepared after.
        follows: Head,
        /// The proposing writer's identity.
        writer: u64,
        /// The batch's sequence within its writer.
        seq: u64,
        /// Leader proposal stamp in ms.
        proposed_ms: u64,
    },
    /// A change to one database's managed-key catalog, emptied of its
    /// material: the device keeps no catalog, but the entry moves the
    /// group head as it does on members.
    Keys {
        /// Database identifier bytes.
        #[serde(with = "byte_string")]
        db: Vec<u8>,
        /// Leader proposal stamp in ms.
        #[serde(default)]
        proposed_ms: u64,
    },
    /// New histories carry entropy independent of the public numeric incarnation.
    SaltedIncarnation {
        /// Public history identifier.
        incarnation: u64,
        /// Entity-validator history salt agreed by the group.
        salt: [u8; 32],
        /// Leader proposal time in ms.
        proposed_ms: u64,
    },
}

impl WireWrite {
    fn proposed_ms(&self) -> u64 {
        match self {
            Self::Patch { proposed_ms, .. }
            | Self::MultiPatch { proposed_ms, .. }
            | Self::Batch { proposed_ms, .. }
            | Self::Deploy { proposed_ms, .. }
            | Self::Remove { proposed_ms, .. }
            | Self::Keys { proposed_ms, .. }
            | Self::Incarnation { proposed_ms, .. }
            | Self::SaltedIncarnation { proposed_ms, .. } => *proposed_ms,
        }
    }
}

pub type WireSnapshot = flower_protocol::SyncSnapshot;
pub type WireBatch = flower_protocol::SyncBatch<WireWrite>;

/// One sync run's progress.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SyncProgress {
    /// Entries applied.
    pub applied: usize,
    /// Position synced through.
    pub current: u64,
    /// Whether a snapshot installed.
    pub snapshot: bool,
}

/// A sync-down client over a device engine.
#[derive(Clone)]
pub struct SyncClient {
    transport: Arc<dyn Transport>,
    credentials: Option<Credentials>,
    engine: Arc<tokio::sync::Mutex<Engine>>,
    build_runtime: DeviceRuntimeBuilder,
    timeout: Duration,
    restored: Arc<std::sync::atomic::AtomicBool>,
    /// The group followed, when not the root.
    group: Option<String>,
}

impl SyncClient {
    /// Pull through a transport into a device engine. Credentials
    /// ride every pull; each pull times out after 60 s unless
    /// [`SyncClient::with_timeout`] says otherwise.
    pub fn new(
        transport: Arc<dyn Transport>,
        credentials: Option<Credentials>,
        engine: Arc<tokio::sync::Mutex<Engine>>,
        build_runtime: DeviceRuntimeBuilder,
    ) -> Self {
        SyncClient {
            transport,
            credentials,
            engine,
            build_runtime,
            timeout: DEFAULT_TIMEOUT,
            restored: Arc::default(),
            group: None,
        }
    }

    #[cfg(test)]
    fn test_device(store: flower_engine::GroupStore) -> Self {
        Self::new(
            crate::testing::MockTransport::scripted([]),
            None,
            Arc::new(tokio::sync::Mutex::new(Engine::new(store))),
            Arc::new(|_, _, _| unreachable!()),
        )
    }

    /// Follow `group`'s history instead of the root's: a device follows
    /// one group, and holds the databases that group owns.
    pub fn with_group(mut self, group: impl Into<String>) -> Self {
        self.group = Some(group.into());
        self
    }

    /// Set the per-pull timeout.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// The local sync position, zero when never synced.
    pub async fn position(&self) -> Result<u64, FlowerError> {
        let engine = self.engine.lock().await;
        read_position(&engine)
    }

    /// The group incarnation this replica follows, zero until adopted.
    pub async fn incarnation(&self) -> Result<u64, FlowerError> {
        let engine = self.engine.lock().await;
        read_incarnation(&engine)
    }

    /// Pull and apply one batch of up to `limit` entries. If another pull
    /// advances the device during the download, report its position without
    /// applying the overlapping batch. The next pull starts there.
    pub async fn sync_once(&self, limit: u64) -> Result<SyncProgress, FlowerError> {
        let since = self
            .position_for_pull(self.engine.clone().lock_owned().await)
            .await?;
        let body = self.download(since, limit).await?;
        self.apply_download(since, body, None)
            .await?
            .ok_or(FlowerError::Cancelled)
    }

    // Shutdown may interrupt a wait for the device. Once a local install
    // owns it, keep awaiting that install so no detached writer survives.
    async fn lock_for_pull(
        &self,
        shutdown: Option<&mut watch::Receiver<bool>>,
    ) -> Option<OwnedMutexGuard<Engine>> {
        let lock = self.engine.clone().lock_owned();
        let Some(shutdown) = shutdown else {
            return Some(lock.await);
        };
        tokio::select! {
            biased;
            _ = shutdown.wait_for(|&stop| stop) => None,
            engine = lock => Some(engine),
        }
    }

    async fn apply_download(
        &self,
        since: u64,
        body: download::Download,
        shutdown: Option<&mut watch::Receiver<bool>>,
    ) -> Result<Option<SyncProgress>, FlowerError> {
        match body {
            download::Download::Memory(bytes) => {
                let size = bytes.len() as u64;
                self.receive_batch(since, Cursor::new(bytes), size, shutdown)
                    .await
            }
            download::Download::File(reader, size) => {
                self.receive_batch(since, reader, size, shutdown).await
            }
        }
    }

    async fn receive_batch(
        &self,
        since: u64,
        mut reader: impl BufRead + Seek + Send + 'static,
        size: u64,
        shutdown: Option<&mut watch::Receiver<bool>>,
    ) -> Result<Option<SyncProgress>, FlowerError> {
        // Even a small body can expand into a large batch. Validate its
        // schema and checksum before taking the device lock. Coverage and
        // lineage must still be checked against the locked position.
        let ((batch, cache), reader) = tokio::task::spawn_blocking(move || {
            download::decode(&mut reader, size).map(|decoded| (decoded, reader))
        })
        .await
        .map_err(|e| FlowerError::Engine(e.to_string()))?
        .map_err(batch_decode)?;
        let Some(mut engine) = self.lock_for_pull(shutdown).await else {
            return Ok(None);
        };
        let client = self.clone();
        tokio::task::spawn_blocking(move || {
            client.apply_decoded(&mut engine, since, batch, reader, cache)
        })
        .await
        .map_err(|e| FlowerError::Engine(e.to_string()))?
        .map(Some)
    }

    fn apply_decoded(
        &self,
        engine: &mut Engine,
        since: u64,
        batch: incremental::Batch<WireWrite>,
        reader: impl BufRead + Seek,
        cache: Option<io::BufReader<std::fs::File>>,
    ) -> Result<SyncProgress, FlowerError> {
        match batch {
            incremental::Batch::Buffered(batch) => self.apply_received(
                engine,
                Some(since),
                &batch,
                reader,
                batch.entries.iter().map(Ok),
            ),
            incremental::Batch::Replay(batch) if batch.entries.is_empty() => self.apply_received(
                engine,
                Some(since),
                &batch,
                reader,
                std::iter::empty::<io::Result<WireEntry>>(),
            ),
            incremental::Batch::Replay(batch) => {
                if let Some(cache) = cache {
                    drop(reader);
                    let entries =
                        incremental::cached_entries(cache, &batch).map_err(batch_decode)?;
                    return self.apply_received(engine, Some(since), &batch, io::empty(), entries);
                }
                let entries = incremental::entries(reader, &batch).map_err(batch_decode)?;
                self.apply_received(engine, Some(since), &batch, io::empty(), entries)
            }
        }
    }

    /// Apply one batch to the device engine. The batch's incarnation is
    /// checked first: another history refuses the batch with
    /// [`FlowerError::HistoryChanged`], and a server without one yet
    /// applies nothing while this replica follows one (see the module
    /// docs). A snapshot batch installs all its views atomically, then
    /// moves the position to the snapshot's covered index. An entry
    /// batch first finishes any interrupted install, checks the batch
    /// against the position, then applies entries in index order. Each
    /// transaction commits its effects and position together. A rejected
    /// patch leaves a durable prefix, as does a failed commit.
    pub async fn apply_batch(&self, batch: &WireBatch) -> Result<SyncProgress, FlowerError> {
        let mut engine = self.engine.lock().await;
        let image = batch
            .snapshot
            .as_ref()
            .map_or(&[][..], |s| s.bytes.as_slice());
        self.apply_received(
            &mut engine,
            None,
            batch,
            image,
            batch.entries.iter().map(Ok),
        )
    }

    fn apply_received<W, E: Borrow<WireEntry>>(
        &self,
        engine: &mut Engine,
        requested: Option<u64>,
        batch: &flower_protocol::SyncBatch<W>,
        image: impl BufRead,
        entries: impl ExactSizeIterator<Item = io::Result<E>>,
    ) -> Result<SyncProgress, FlowerError> {
        let unchanged = |position| SyncProgress {
            applied: 0,
            current: position,
            snapshot: false,
        };
        if !batch.supported_version() {
            return Err(FlowerError::Unsupported(format!(
                "sync state machine version {}, expected {}",
                batch.version,
                flower_protocol::SYNC_VERSION
            )));
        }
        let mut position = read_position(engine)?;
        let mut since = requested.unwrap_or(position);
        let local = read_incarnation(engine)?;
        let fresh = batch.snapshot.is_some() || position == 0;
        let Lineage::Apply(mut adopt) = lineage(local, batch.incarnation, fresh)? else {
            return Ok(unchanged(position));
        };
        let pending = Self::pending_install(engine)?;
        if let Some((index, history)) = pending {
            // A failed reload may have published the rows but not yet
            // recorded their history. Check it before resuming the install.
            if matches!(lineage(history, batch.incarnation, false)?, Lineage::Wait) {
                return Ok(unchanged(position));
            }
            if batch.snapshot.is_none() && requested.is_none() && batch.since == index {
                // A direct delta can start at either the durable position
                // or the position the pending snapshot will establish.
                since = index;
            }
        }
        batch.validate(since).map_err(FlowerError::Decode)?;
        // A concurrent pull can overtake a download. Request its suffix
        // from the new position without disturbing any newer install.
        if requested.is_some() && position > since {
            return Ok(unchanged(position));
        }
        if batch.snapshot.is_none()
            && let Some((index, history)) = pending
        {
            self.resume_install(engine, false)?;
            position = index;
            // The snapshot settled adoption. Even an unlabelled snapshot
            // past position zero is no longer a fresh replica.
            if index != 0 || history != 0 {
                adopt = None;
            }
            if position > since && (requested.is_some() || batch.current <= position) {
                return Ok(unchanged(position));
            }
        }
        if let Some(snapshot) = &batch.snapshot {
            if pending.is_some_and(|(index, _)| snapshot.last_index < index) {
                return Err(FlowerError::Decode(
                    "snapshot conflicts with pending install".into(),
                ));
            }
            self.install_image(
                engine,
                snapshot.last_index,
                adopt.unwrap_or(0),
                image,
                false,
            )?;
            return Ok(SyncProgress {
                applied: 0,
                current: snapshot.last_index,
                snapshot: true,
            });
        }
        drop(image);
        self.restore_catalog(engine, position)?;
        let current = batch.current;
        // Only a direct batch can overlap here. Its entries were validated
        // above and the recovered snapshot already contains the prefix.
        let skip = if position > since {
            batch
                .entries
                .partition_point(|entry| entry.index <= position)
        } else {
            0
        };
        let entries = entries.skip(skip);
        let applied = entries.len();
        self.apply_entries(engine, entries, &mut adopt, current, batch.incarnation)?;
        // A range of blanks or membership changes has no data commit.
        if applied == 0 && current > position {
            let write = engine.store().begin_write().map_err(engine_err)?;
            record_position(&write, current, &mut adopt)?;
            write.commit().map_err(engine_err)?;
        }
        Ok(SyncProgress {
            applied,
            current,
            snapshot: false,
        })
    }

    /// Sync until a pull no longer advances the position, then
    /// return the final progress.
    pub async fn sync_catch_up(&self, limit: u64) -> Result<SyncProgress, FlowerError> {
        loop {
            let before = self.position().await?;
            let progress = self.sync_once(limit).await?;
            if progress.current <= before {
                return Ok(progress);
            }
        }
    }

    /// Run sync until shutdown flips true or its sender drops: catch
    /// up, sleep, repeat. Shutdown interrupts a download or a wait for the
    /// device lock. Any installation already in progress finishes before
    /// returning. A server that is temporarily refusing downloads and names
    /// a retry delay is asked again after at least that long, with backoff.
    /// Any other error aborts for the supervisor.
    pub async fn run_forever(
        &self,
        interval: Duration,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<(), FlowerError> {
        let mut refusals = 0u32;
        loop {
            let Some(engine) = self.lock_for_pull(Some(&mut shutdown)).await else {
                return Ok(());
            };
            let since = self.position_for_pull(engine).await?;
            let body = tokio::select! {
                biased;
                _ = shutdown.wait_for(|&stop| stop) => return Ok(()),
                body = self.download(since, 512) => body,
            };
            let body = match body {
                Ok(body) => body,
                // Many devices can need a snapshot at once, e.g. after an upgrade.
                Err(error) if error.is_transient() => {
                    let advice = error.problem().and_then(|problem| problem.retry_after_ms);
                    if advice.is_none() {
                        return Err(error);
                    }
                    let wait = retry_delay(&RetryPolicy::default(), refusals, advice);
                    refusals = refusals.saturating_add(1);
                    tokio::select! {
                        biased;
                        _ = shutdown.wait_for(|&stop| stop) => return Ok(()),
                        () = tokio::time::sleep(wait) => continue,
                    }
                }
                Err(error) => return Err(error),
            };
            refusals = 0;
            let Some(progress) = self
                .apply_download(since, body, Some(&mut shutdown))
                .await?
            else {
                return Ok(());
            };
            if progress.current > since {
                continue;
            }
            tokio::select! {
                _ = tokio::time::sleep(interval) => {}
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        return Ok(());
                    }
                }
            }
        }
    }

    /// Control entries need their own publication fences. A deployment
    /// activates idempotently before opening the position transaction.
    fn apply_control(
        &self,
        engine: &mut Engine,
        entry: &WireEntry,
        adopt: &mut Option<u64>,
        through: u64,
        batch_incarnation: u64,
    ) -> Result<(), FlowerError> {
        let mut register = None;
        if let WireWrite::Deploy {
            db,
            module,
            wasm,
            manifest,
            identity,
            bindings,
            ..
        } = &entry.write
        {
            check_remote_db(db)?;
            let value = parse_value(manifest).map_err(engine_err)?;
            let read = engine.store().begin_read().map_err(engine_err)?;
            let active = read
                .meta(db, &code_identity_key(module))
                .map_err(engine_err)?;
            // As members apply it: a database that does not serve
            // here, or that a prepared transaction holds, takes no
            // deployment, nor does a module whose data, or a queue it
            // declares, is being purged.
            let refused = flower_engine::txn::unwritable(&read, db)
                .map_err(engine_err)?
                .is_some()
                || flower_engine::purge::activation_refusal(&read, db, module, &value)
                    .map_err(engine_err)?
                    .is_some();
            if !refused && active.as_deref() == Some(identity.as_slice()) {
                engine.cancel_open_staging(db, module).map_err(engine_err)?;
                // A crash after the first activation may leave the code
                // durable but the database absent from the registry.
                // Recover the runtime without advancing its code era.
                if !engine.is_deployed(db, module) {
                    let modules =
                        self.prepare_modules(&read, std::slice::from_ref(db), Some(engine))?;
                    engine.exclusive(|engine| {
                        for (module, runtime) in modules {
                            module.install(engine, runtime);
                        }
                    });
                }
            } else if !refused {
                let runtime =
                    (self.build_runtime)(module, wasm, &value).map_err(FlowerError::Engine)?;
                let activation = Activation {
                    identity: *identity,
                    bindings: bindings.clone(),
                };
                engine
                    .apply_activation(db, module, wasm, &value, &activation, runtime)
                    .map_err(engine_err)?;
            }
            if !refused {
                engine.set_replicated(db);
                register = Some(db);
            }
        }
        let _guard =
            matches!(entry.write, WireWrite::Keys { .. }).then(|| engine.begin_key_change());
        let staged = engine.store().begin_staged().map_err(engine_err)?;
        let write = staged.write();
        replication::advance_expiry_clock(write, entry.write.proposed_ms()).map_err(engine_err)?;
        Head::Entry(entry.index).record(write).map_err(engine_err)?;
        record_position(write, through, adopt)?;
        match &entry.write {
            WireWrite::Deploy { .. } => {
                if let Some(db) = register {
                    replication::register(write, db).map_err(engine_err)?;
                }
            }
            WireWrite::Remove {
                db, module, purge, ..
            } => {
                check_remote_db(db)?;
                // As on members, an accepted purge can register a database
                // even if the module was never deployed. A refusal cannot.
                if engine
                    .removal_refusal(&staged.read(), db, module, *purge)
                    .map_err(engine_err)?
                    .is_none()
                {
                    replication::register(write, db).map_err(engine_err)?;
                }
                if engine
                    .commit_removal(staged, db, module, *purge)
                    .map_err(engine_err)?
                    .is_ok()
                {
                    engine.set_replicated(db);
                }
                return Ok(());
            }
            WireWrite::Keys { db, .. } => {
                // Invalidate derived values even though the device holds no key material.
                check_remote_db(db)?;
                engine.drop_key_readers(write, db).map_err(engine_err)?;
            }
            WireWrite::Incarnation { incarnation, .. }
            | WireWrite::SaltedIncarnation { incarnation, .. } => {
                let salt = match &entry.write {
                    WireWrite::SaltedIncarnation { salt, .. } => Some(salt),
                    _ => None,
                };
                // The batch names the established history. A later
                // competing proposal can name a different one and lose.
                let established = replication::establish_history(write, *incarnation, salt)
                    .map_err(engine_err)?;
                if established != batch_incarnation {
                    return Err(FlowerError::Decode("sync incarnation mismatch".into()));
                }
                if established != 0
                    && write
                        .meta_u64(SYNC_DB, SYNC_INCARNATION)
                        .map_err(engine_err)?
                        == 0
                {
                    write
                        .set_meta_u64(SYNC_DB, SYNC_INCARNATION, established)
                        .map_err(engine_err)?;
                }
            }
            _ => unreachable!("patches and batches use staged application"),
        }
        staged.commit().map_err(engine_err)
    }

    /// The user-supplied builder may consult an EngineReader. It must
    /// never run while the catalog is exclusively locked.
    fn prepare_modules(
        &self,
        read: &ReadTxn,
        dbs: &[Vec<u8>],
        loaded: Option<&Engine>,
    ) -> Result<Vec<ReadyModule>, ReloadError> {
        let mut modules = Vec::new();
        let mut failed = None;
        for db in dbs {
            if !flower_engine::placement::modules_ready(read, db).map_err(engine_err)? {
                continue;
            }
            let rows = read
                .scan_meta_prefix(db, CODE_IDENTITY_PREFIX)
                .map_err(engine_err)?;
            for (name, identity) in &rows {
                let module = String::from_utf8(name[CODE_IDENTITY_PREFIX.len()..].to_vec())
                    .map_err(|_| FlowerError::Decode("bad module name".to_string()))?;
                if loaded.is_some_and(|engine| engine.is_deployed(db, &module)) {
                    continue;
                }
                let hash: [u8; 32] = identity.as_slice().try_into().map_err(|_| {
                    FlowerError::Decode(format!(
                        "code identity for `{module}` has {} bytes, want 32",
                        identity.len()
                    ))
                })?;
                read.with_code(db, &hash, |wasm, manifest| -> Result<(), FlowerError> {
                    let value = parse_value(manifest).map_err(engine_err)?;
                    let plan = PreparedReload::new(db, &module, &value).map_err(engine_err)?;
                    // A marker commits every view. Even if one builder fails,
                    // validate the remaining code before allowing recovery.
                    if failed.is_none() {
                        match (self.build_runtime)(&module, wasm, &value) {
                            Ok(runtime) => modules.push((plan, runtime)),
                            Err(error) => {
                                modules.clear();
                                failed = Some(error);
                            }
                        }
                    }
                    Ok(())
                })
                .map_err(engine_err)?
                .ok_or_else(|| FlowerError::Decode(format!("code missing for `{module}`")))??;
            }
        }
        match failed {
            Some(error) => Err(ReloadError::Builder(error)),
            None => Ok(modules),
        }
    }
}

// A replicated database must never alias the device's recovery state or
// offline queue, whether its rows arrive by image or by entry.
fn check_remote_db(db: &[u8]) -> Result<(), FlowerError> {
    if db == SYNC_DB || db == flower_engine::intent::INTENT_DB {
        return Err(FlowerError::Decode(
            "sync targets a device-local database".into(),
        ));
    }
    Ok(())
}

/// Read the persisted sync position.
fn read_position(engine: &Engine) -> Result<u64, FlowerError> {
    let read = engine.store().begin_read().map_err(engine_err)?;
    read.meta_u64(SYNC_DB, SYNC_POS).map_err(engine_err)
}

/// Read the followed group incarnation, zero when none is adopted.
fn read_incarnation(engine: &Engine) -> Result<u64, FlowerError> {
    let read = engine.store().begin_read().map_err(engine_err)?;
    read.meta_u64(SYNC_DB, SYNC_INCARNATION).map_err(engine_err)
}

/// Record the sync position inside an open transaction; a pending
/// adoption commits with it, so the incarnation is adopted exactly
/// when the first position from that history lands.
fn record_position(
    write: &WriteTxn,
    position: u64,
    adopt: &mut Option<u64>,
) -> Result<(), FlowerError> {
    write
        .set_meta_u64(SYNC_DB, SYNC_POS, position)
        .map_err(engine_err)?;
    if let Some(incarnation) = adopt.take() {
        write
            .set_meta_u64(SYNC_DB, SYNC_INCARNATION, incarnation)
            .map_err(engine_err)?;
    }
    Ok(())
}

/// A batch's place in the history this replica follows.
enum Lineage {
    /// The followed history, or one the replica cannot tell apart:
    /// apply, adopting the incarnation given (if any) with the first
    /// position write.
    Apply(Option<u64>),
    /// The server has not established an incarnation while this
    /// replica follows one: apply nothing until it has.
    Wait,
}

/// Place a batch from incarnation `remote` against the followed
/// `local` before anything applies. Another non-zero incarnation is
/// a different history and refuses. A replica following none adopts
/// the server's only when `fresh`, holding nothing a different history
/// could have written (position zero, or a snapshot replacing it all).
fn lineage(local: u64, remote: u64, fresh: bool) -> Result<Lineage, FlowerError> {
    match (local, remote) {
        (0, 0) => Ok(Lineage::Apply(None)),
        (0, remote) => Ok(Lineage::Apply(fresh.then_some(remote))),
        (_, 0) => Ok(Lineage::Wait),
        (local, remote) if local == remote => Ok(Lineage::Apply(None)),
        (local, remote) => Err(FlowerError::HistoryChanged { local, remote }),
    }
}

fn batch_decode(error: std::io::Error) -> FlowerError {
    FlowerError::Decode(format!("sync batch: {error}"))
}

fn sync_decode(error: std::io::Error) -> FlowerError {
    FlowerError::Decode(format!("snapshot file: {error}"))
}
