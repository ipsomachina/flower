//! Dependency certificates: what a read observed, so a later commit can
//! tell whether it could change the result.
//!
//! An evaluation's session records a dependency for every read (records
//! present or absent, collection scans, index ranges, derived instances).
//! [`Certificate::observe`] flattens them: derived-instance reads expand,
//! transitively, into the edges their outcomes recorded (staged in the
//! session, else committed), so a certificate names only records and
//! ranges. A read that leaves no precise dependency (retained history,
//! timer rows) records [`volatile_dep`]; reading the clock through `now`
//! records [`time_dep`]; resolving a managed key records [`keys_dep`].
//! All three are reserved record dependencies that no write ever names,
//! so derived outcomes keep them in their persisted edges and older
//! members decode them as ordinary records. A certificate that met the
//! first is *broad*: every change to its database may affect it. One
//! that met the second is [`Validity::Polled`]; one whose evaluation
//! declared `changes_at` holds [`Validity::Until`] that instant. One
//! that met the third [reads keys](Certificate::reads_keys): a change to
//! the key catalog, which moves no database, may affect it. A fourth,
//! [`module_dep`], names another module's surface for derived outcomes
//! only: certificates leave it out, since their code version covers it.
//!
//! A [`ChangeSet`] names one commit's writes to one database: records by
//! key and index entries by components. [`Certificate::touched_by`]
//! decides whether a change set can affect a certificate: an exact
//! record, a record inside a scanned collection range, or an index entry
//! inside a read index range. Code changes touch everything; callers
//! compare code versions besides.
//!
//! The [`ChangeJournal`] retains recent change sets per database as one
//! contiguous chain of revisions, recorded by the commit before it
//! becomes visible, so a certificate taken at revision `r` stays valid at
//! a later revision `R` exactly when no retained change in `(r, R]`
//! touches it. A revision that skips ahead (a bump nobody recorded, a
//! snapshot install) or goes back starts a new chain, and certificates
//! anchored to the old one never validate again.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

mod graph;

pub(crate) use graph::served;
pub use graph::{Graph, Instance};

use crate::derived::IndexChange;
use crate::error::{Error, Result};
use crate::patch::Patch;
use crate::session::Staged;
use crate::storage::ReadTxn;
use crate::storage::keys::{
    DEP_DERIVED, DepKey, RangeDep, collection_range_matches, decode_dep_key, encode_derived_key,
    encode_record_dep, encode_record_key, index_range_matches,
};

/// Reserved collection ID of the marker dependencies: interning assigns
/// IDs upward from one, so no collection reaches it.
const RESERVED_COLLECTION: u32 = u32::MAX;
/// Marker key: the evaluation polled the clock.
const TIME_KEY: &[u8] = b"$time";
/// Marker key: the evaluation read something no dependency names.
const VOLATILE_KEY: &[u8] = b"$volatile";
/// Marker key: the evaluation resolved a managed key.
const KEYS_KEY: &[u8] = b"$keys";
/// Marker key prefix: the evaluation reached another module's surface.
const MODULE_KEY: &[u8] = b"$module\0";
/// Default number of dependencies a read certificate can expand before
/// it turns broad. See [`crate::engine::EngineReader::set_certificate_max_dependencies`].
pub const MAX_DEPENDENCIES: usize = 4096;
/// Default byte budget for recent changes, across this engine's databases.
pub const DEFAULT_CHANGE_JOURNAL_BYTES: usize = 16 * 1024 * 1024;
/// Former journal change count, retained for source compatibility.
#[deprecated(note = "use DEFAULT_CHANGE_JOURNAL_BYTES for the journal budget")]
pub const JOURNAL_CHANGES: usize = 4096;
/// Former journal key count, retained for source compatibility.
#[deprecated(note = "use DEFAULT_CHANGE_JOURNAL_BYTES for the journal budget")]
pub const JOURNAL_KEYS: usize = 1 << 16;

/// The dependency a clock poll records.
pub fn time_dep() -> Vec<u8> {
    encode_record_dep(RESERVED_COLLECTION, TIME_KEY).unwrap_or_default()
}

/// The dependency an untracked read records.
pub fn volatile_dep() -> Vec<u8> {
    encode_record_dep(RESERVED_COLLECTION, VOLATILE_KEY).unwrap_or_default()
}

/// The dependency resolving a managed key records: the whole key catalog.
pub fn keys_dep() -> Vec<u8> {
    encode_record_dep(RESERVED_COLLECTION, KEYS_KEY).unwrap_or_default()
}

/// The dependency reading `module`'s collections or derived values
/// from another module records, refused reads included: what its
/// exports, read rules, contracts and structures say, which change
/// only when it activates, and its activation drops every outcome that
/// recorded this. Certificates leave it out: their code version covers
/// every module.
pub fn module_dep(module: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(MODULE_KEY.len() + module.len());
    key.extend_from_slice(MODULE_KEY);
    key.extend_from_slice(module.as_bytes());
    encode_record_dep(RESERVED_COLLECTION, &key).unwrap_or_default()
}

/// How long a result stays valid without commits.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Validity {
    /// Until a commit changes what it observed.
    #[default]
    Stable,
    /// Until the wall clock reaches this instant (milliseconds since
    /// the Unix epoch), as the evaluation declared with `changes_at`.
    Until(u64),
    /// The evaluation polled the clock: any later instant may differ.
    Polled,
}

impl Validity {
    /// What an evaluation at `timestamp_ms` declared: a poll wins over a
    /// declaration, and a declared instant not after the evaluation's
    /// own time counts as a poll, so a stale declaration never spins.
    pub fn declared(polled: bool, changes_at: Option<f64>, timestamp_ms: u64) -> Self {
        match changes_at {
            _ if polled => Validity::Polled,
            None => Validity::Stable,
            Some(at) if at.is_nan() || at <= timestamp_ms as f64 => Validity::Polled,
            Some(at) if at >= u64::MAX as f64 => Validity::Stable,
            Some(at) => Validity::Until(at.ceil() as u64),
        }
    }

    /// The earlier-expiring of two validities.
    pub fn min(self, other: Validity) -> Validity {
        match (self, other) {
            (Validity::Polled, _) | (_, Validity::Polled) => Validity::Polled,
            (Validity::Until(a), Validity::Until(b)) => Validity::Until(a.min(b)),
            (Validity::Until(at), Validity::Stable) | (Validity::Stable, Validity::Until(at)) => {
                Validity::Until(at)
            }
            (Validity::Stable, Validity::Stable) => Validity::Stable,
        }
    }

    /// Whether a result evaluated at `evaluated_ms` still holds at
    /// `now_ms`.
    pub fn holds(self, evaluated_ms: u64, now_ms: u64) -> bool {
        match self {
            Validity::Stable => true,
            Validity::Until(at) => evaluated_ms <= now_ms && now_ms < at,
            Validity::Polled => false,
        }
    }
}

/// What one evaluation observed, flattened to records and ranges.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Certificate {
    /// Exact record dependencies, as encoded record dependency keys.
    #[serde(serialize_with = "crate::storage::overlay::serialize_set")]
    records: HashSet<Vec<u8>>,
    /// Collection scans: collection ID and bounds over full record keys.
    scans: Vec<(u32, RangeDep)>,
    /// Index range reads: index ID and bounds.
    ranges: Vec<(u32, RangeDep)>,
    /// Some read named no dependency, or there were too many: every
    /// change counts.
    broad: bool,
    /// Some read resolved a managed key: key-catalog changes count.
    keys: bool,
    /// How long the result holds without commits.
    validity: Validity,
    /// Approximate retained bytes.
    bytes: usize,
}

impl Certificate {
    /// A certificate every change touches.
    pub fn broad() -> Self {
        Certificate {
            broad: true,
            ..Certificate::default()
        }
    }

    /// Flatten an evaluation's recorded dependencies: derived-instance
    /// reads expand into their outcomes' edges, staged in `staged` or
    /// else committed in `read`, transitively; markers decide breadth and
    /// validity. Past [`MAX_DEPENDENCIES`] the certificate turns broad.
    pub fn observe(
        read: &ReadTxn,
        staged: &Staged,
        db: &[u8],
        deps: Vec<Vec<u8>>,
        changes_at: Option<f64>,
        timestamp_ms: u64,
    ) -> Result<Self> {
        Self::expand(read, staged, db, deps, changes_at, timestamp_ms, None)
    }

    /// [`Self::observe`] with the engine's limit for read certificates.
    pub(crate) fn observe_with_limit(
        read: &ReadTxn,
        staged: &Staged,
        db: &[u8],
        deps: Vec<Vec<u8>>,
        changes_at: Option<f64>,
        timestamp_ms: u64,
        max_dependencies: usize,
    ) -> Result<Self> {
        Self::expand(
            read,
            staged,
            db,
            deps,
            changes_at,
            timestamp_ms,
            Some(max_dependencies),
        )
    }

    /// Transaction proofs (no read limit) count the first MAX_DEPENDENCIES
    /// even when broad. Compact reads can stop as soon as the pending work
    /// exceeds their limit, before copying or expanding any more edges.
    fn expand(
        read: &ReadTxn,
        staged: &Staged,
        db: &[u8],
        deps: Vec<Vec<u8>>,
        changes_at: Option<f64>,
        timestamp_ms: u64,
        read_limit: Option<usize>,
    ) -> Result<Self> {
        let time = time_dep();
        let volatile = volatile_dep();
        let keys = keys_dep();
        let mut certificate = Certificate::default();
        let mut polled = false;
        let mut expanded = HashSet::new();
        let mut queue: VecDeque<Vec<u8>> = deps.into();
        let mut remaining = read_limit.unwrap_or(MAX_DEPENDENCIES);
        let mut overflow: Cow<'_, [Vec<u8>]> = Cow::Borrowed(&[]);
        while remaining > 0 && (read_limit.is_none() || queue.len() <= remaining) {
            let Some(dep) = queue.pop_front() else { break };
            remaining -= 1;
            if dep == time {
                polled = true;
                continue;
            }
            if dep == volatile {
                certificate.broad = true;
                continue;
            }
            if dep == keys {
                certificate.keys = true;
                continue;
            }
            let (key, used) = decode_dep_key(&dep)?;
            if used != dep.len() {
                return Err(Error::corrupt("trailing dependency bytes"));
            }
            // A module marker: the code version stands for it.
            if let DepKey::Record { collection, .. } = &key
                && *collection == RESERVED_COLLECTION
            {
                continue;
            }
            certificate.bytes += dep.len() + 32;
            match key {
                DepKey::Record { .. } => {
                    certificate.records.insert(dep);
                }
                DepKey::CollectionRange { collection, range } => {
                    certificate.scans.push((collection, range));
                }
                DepKey::Range { index, range } => certificate.ranges.push((index, range)),
                DepKey::Derived { definition, args } => {
                    if !expanded.insert(dep) {
                        continue;
                    }
                    let key = encode_derived_key(db, definition, &args)?;
                    let edges = match staged.staged_observed(&key) {
                        Some(edges) => Cow::Borrowed(edges),
                        None => Cow::Owned(read.dependent_edges(db, definition, &args)?),
                    };
                    if read_limit.is_some() && edges.len() > remaining - queue.len() {
                        overflow = edges;
                        break;
                    }
                    match edges {
                        Cow::Borrowed(edges) => queue.extend(edges.iter().cloned()),
                        Cow::Owned(edges) => queue.extend(edges),
                    }
                }
            }
        }
        if !queue.is_empty() || !overflow.is_empty() {
            certificate.broad = true;
            // Clock and key-catalog changes can wake a watch between commits.
            // An unexpanded derived dependency may contain either kind.
            for pending in queue.iter().chain(overflow.iter()) {
                if pending.first() == Some(&DEP_DERIVED) && !expanded.contains(pending) {
                    polled = true;
                    certificate.keys = true;
                    break;
                }
                polled |= *pending == time;
                certificate.keys |= *pending == keys;
            }
        }
        certificate.validity = Validity::declared(polled, changes_at, timestamp_ms);
        Ok(certificate)
    }

    /// Once every database change counts, a watch needs only the clock
    /// and key-catalog markers. Transaction proofs still count their
    /// dependencies, so only compact certificates used by readers.
    pub(crate) fn compact(self) -> Self {
        if self.broad {
            Self {
                keys: self.keys,
                validity: self.validity,
                ..Self::broad()
            }
        } else {
            self
        }
    }

    /// What one evaluation recorded itself, without expanding derived
    /// reads, and the derived instances it read (see [`Graph`]). A
    /// clock poll makes it [`Validity::Polled`]; it declares no instant.
    pub fn direct(deps: &[Vec<u8>]) -> Result<(Self, Vec<graph::Instance>)> {
        let time = time_dep();
        let volatile = volatile_dep();
        let keys = keys_dep();
        let mut certificate = Certificate::default();
        let mut instances = Vec::new();
        let mut polled = false;
        for dep in deps {
            if *dep == time {
                polled = true;
                continue;
            }
            if *dep == volatile {
                certificate.broad = true;
                continue;
            }
            if *dep == keys {
                certificate.keys = true;
                continue;
            }
            let (key, used) = decode_dep_key(dep)?;
            if used != dep.len() {
                return Err(Error::corrupt("trailing dependency bytes"));
            }
            match key {
                DepKey::Derived { definition, args } => {
                    instances.push((definition, args));
                    continue;
                }
                DepKey::Record { .. } => {
                    certificate.records.insert(dep.clone());
                }
                DepKey::CollectionRange { collection, range } => {
                    certificate.scans.push((collection, range));
                }
                DepKey::Range { index, range } => certificate.ranges.push((index, range)),
            }
            certificate.bytes += dep.len() + 32;
        }
        certificate.validity = Validity::declared(polled, None, 0);
        Ok((certificate, instances))
    }

    /// How many records and ranges it names.
    pub fn dependencies(&self) -> usize {
        self.records.len() + self.scans.len() + self.ranges.len()
    }

    /// Whether every change counts.
    pub fn is_broad(&self) -> bool {
        self.broad
    }

    /// Whether it resolved a managed key, so a key-catalog change may
    /// affect it though no database moved.
    pub fn reads_keys(&self) -> bool {
        self.keys
    }

    /// Whether it observed nothing: only code changes and nothing on
    /// the clock or the key catalog can affect it.
    pub fn is_empty(&self) -> bool {
        !self.broad
            && !self.keys
            && self.validity == Validity::Stable
            && self.records.is_empty()
            && self.scans.is_empty()
            && self.ranges.is_empty()
    }

    /// How long the result holds without commits.
    pub fn validity(&self) -> Validity {
        self.validity
    }

    /// Approximate retained bytes.
    pub fn allocation_cost(&self) -> usize {
        self.bytes + 64
    }

    /// Whether a commit's changes can affect the result.
    pub fn touched_by(&self, changes: &ChangeSet) -> bool {
        if self.broad || changes.everything {
            return true;
        }
        if changes.records.iter().any(|record| {
            self.records.contains(&record.dep)
                || self.scans.iter().any(|(collection, range)| {
                    *collection == record.collection
                        && collection_range_matches(range, &record.full)
                })
        }) {
            return true;
        }
        changes.indexes.iter().any(|(index, components, primary)| {
            self.ranges
                .iter()
                .any(|(id, range)| id == index && index_range_matches(range, components, primary))
        })
    }

    /// What two evaluations observed together: touched when either is,
    /// valid while both are.
    pub fn merge(&mut self, other: &Certificate) {
        self.broad |= other.broad;
        self.keys |= other.keys;
        self.records.extend(other.records.iter().cloned());
        self.scans.extend(other.scans.iter().cloned());
        self.ranges.extend(other.ranges.iter().cloned());
        self.validity = self.validity.min(other.validity);
        self.bytes += other.bytes;
    }
}

/// One changed record, keyed every way a certificate looks it up.
#[derive(Clone, Debug)]
struct ChangedRecord {
    collection: u32,
    /// Encoded record dependency.
    dep: Vec<u8>,
    /// Full encoded record key, for collection-range bounds.
    full: Vec<u8>,
}

/// One commit's writes to one database.
#[derive(Clone, Debug)]
pub struct ChangeSet {
    db: Vec<u8>,
    /// Code or everything changed.
    everything: bool,
    records: Vec<ChangedRecord>,
    indexes: Vec<IndexChange>,
}

impl ChangeSet {
    /// Writes naming nothing: a commit that changed no data.
    pub fn none(db: &[u8]) -> Self {
        ChangeSet {
            db: db.to_vec(),
            everything: false,
            records: Vec::new(),
            indexes: Vec::new(),
        }
    }

    /// A change that may affect everything in the database, such as a
    /// deployment.
    pub fn everything(db: &[u8]) -> Self {
        ChangeSet {
            everything: true,
            ..ChangeSet::none(db)
        }
    }

    /// The writes of an applied patch: its records and index entries.
    pub fn of_patch(patch: &Patch) -> Result<Self> {
        let mut changes = ChangeSet::none(&patch.db);
        for record in &patch.records {
            changes.records.push(ChangedRecord {
                collection: record.collection,
                dep: encode_record_dep(record.collection, &record.key)?,
                full: encode_record_key(&patch.db, record.collection, &record.key)?,
            });
        }
        changes.indexes = patch
            .indexes
            .iter()
            .map(|entry| (entry.index, entry.components.clone(), entry.primary.clone()))
            .collect();
        Ok(changes)
    }

    /// Equality buckets affected by this commit, including old and new
    /// components of keys that moved.
    pub(crate) fn buckets(&self) -> impl Iterator<Item = (u32, &[Vec<u8>])> {
        self.indexes
            .iter()
            .map(|(index, parts, _)| (*index, parts.as_slice()))
    }

    /// The database written.
    pub fn db(&self) -> &[u8] {
        &self.db
    }

    /// Whether the change may affect everything.
    pub fn is_everything(&self) -> bool {
        self.everything
    }

    /// Whether the commit wrote nothing.
    pub fn is_empty(&self) -> bool {
        !self.everything && self.records.is_empty() && self.indexes.is_empty()
    }

    /// Retained change, including both encodings of each record key,
    /// each index component, Arc counters and room in the deque.
    fn journal_bytes(&self) -> usize {
        size_of::<Self>()
            + 2 * size_of::<usize>()
            + 2 * size_of::<Change>()
            + self.db.capacity()
            + self.records.capacity() * size_of::<ChangedRecord>()
            + self
                .records
                .iter()
                .map(|record| record.dep.capacity() + record.full.capacity())
                .sum::<usize>()
            + self.indexes.capacity() * size_of::<IndexChange>()
            + self
                .indexes
                .iter()
                .map(|(_, components, primary)| {
                    primary.capacity()
                        + components.capacity() * size_of::<Vec<u8>>()
                        + components.iter().map(Vec::capacity).sum::<usize>()
                })
                .sum::<usize>()
    }
}

/// Where a certificate's evaluation sits in the journal: the chain of
/// its database and the revision it read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Anchor {
    /// The chain's identity.
    pub chain: u64,
    /// The revision the evaluation read.
    pub revision: u64,
}

/// Current journal occupancy across this engine's databases.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ChangeJournalStats {
    /// Retained change sets.
    pub entries: usize,
    /// Estimated retained bytes, including chains with no changes yet.
    pub bytes: usize,
    /// Byte budget. Zero disables tracking.
    pub budget: usize,
}

#[derive(Debug)]
struct Change {
    /// Insertion order across databases.
    sequence: u64,
    changes: Arc<ChangeSet>,
    bytes: usize,
}

/// One database's contiguous run of recorded changes.
#[derive(Debug)]
struct Chain {
    id: u64,
    /// Every change after this revision, through `last`, is retained.
    from: u64,
    last: u64,
    changes: VecDeque<Change>,
    bytes: usize,
}

impl Chain {
    /// Include the database key in both maps, and their entry overhead.
    fn base_bytes(db: &[u8]) -> usize {
        size_of::<Self>() + 2 * (size_of::<Vec<u8>>() + db.len()) + 64
    }

    fn oldest(&self) -> u64 {
        self.changes.front().map_or(self.id, |first| first.sequence)
    }
}

#[derive(Debug, Default)]
struct Journal {
    chains: HashMap<Vec<u8>, Chain>,
    /// One entry per chain, ordered by its oldest retained change or
    /// the first anchor for a database with no recorded changes.
    order: BTreeMap<u64, Vec<u8>>,
    stats: ChangeJournalStats,
    /// Bumped whenever a chain breaks or the journal resets: an anchor
    /// whose mark predates the bump may straddle the break.
    epoch: u64,
    /// Unique identities for chains and changes.
    sequence: u64,
}

impl Journal {
    fn start(&mut self, db: &[u8], revision: u64) {
        self.sequence += 1;
        let id = self.sequence;
        let bytes = Chain::base_bytes(db);
        self.stats.bytes += bytes;
        self.order.insert(id, db.to_vec());
        self.chains.insert(
            db.to_vec(),
            Chain {
                id,
                from: revision,
                last: revision,
                changes: VecDeque::new(),
                bytes,
            },
        );
    }

    /// Preserve other databases' history when one jumps or doesn't fit.
    fn forget(&mut self, db: &[u8]) {
        if let Some(chain) = self.chains.remove(db) {
            self.order.remove(&chain.oldest());
            self.stats.bytes -= chain.bytes;
            self.stats.entries -= chain.changes.len();
        }
        // Even a database with no anchor yet can have a reader between
        // capturing its snapshot and anchoring its result.
        self.epoch += 1;
    }

    /// Retire the oldest changes across all chains. Charge and evict
    /// read-only databases too, so anchor metadata stays bounded.
    fn trim(&mut self) {
        while self.stats.bytes > self.stats.budget {
            let (_, db) = self.order.pop_first().expect("charged chain");
            let chain = self.chains.get_mut(&db).expect("ordered chain");
            if let Some(change) = chain.changes.pop_front() {
                chain.from += 1;
                chain.bytes -= change.bytes;
                self.stats.bytes -= change.bytes;
                self.stats.entries -= 1;
            }
            if chain.changes.is_empty() {
                self.stats.bytes -= chain.bytes;
                self.chains.remove(&db);
                self.epoch += 1;
            } else {
                if chain.changes.capacity() > 4 * chain.changes.len() {
                    chain.changes.shrink_to_fit();
                }
                self.order.insert(chain.oldest(), db);
            }
        }
    }
}

/// Recent commits' change sets, per database, as contiguous chains.
#[derive(Debug)]
pub struct ChangeJournal {
    inner: Mutex<Journal>,
}

impl Default for ChangeJournal {
    fn default() -> Self {
        Self {
            inner: Mutex::new(Journal {
                stats: ChangeJournalStats {
                    budget: DEFAULT_CHANGE_JOURNAL_BYTES,
                    ..Default::default()
                },
                ..Default::default()
            }),
        }
    }
}

impl ChangeJournal {
    fn lock(&self) -> std::sync::MutexGuard<'_, Journal> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Bound retained changes and anchors, evicting old history at once.
    pub fn set_budget(&self, bytes: usize) {
        let mut journal = self.lock();
        journal.stats.budget = bytes;
        journal.trim();
        journal.chains.shrink_to_fit();
    }

    /// Current occupancy and budget.
    pub fn stats(&self) -> ChangeJournalStats {
        self.lock().stats
    }

    /// Record a commit that moved `changes.db()` to `revision`. Callers
    /// record before the commit becomes visible, so every revision a
    /// reader can see is recorded or breaks a chain. A commit always
    /// applies to the revision before it; one that does not continue
    /// its database's chain starts a new one.
    pub fn record(&self, revision: u64, changes: Arc<ChangeSet>) {
        let bytes = changes.journal_bytes();
        let db = changes.db();
        let mut journal = self.lock();
        if revision == 0 || bytes + Chain::base_bytes(db) > journal.stats.budget {
            journal.forget(db);
            return;
        }
        if journal
            .chains
            .get(db)
            .is_some_and(|chain| chain.last != revision - 1)
        {
            journal.forget(db);
        }
        if !journal.chains.contains_key(db) {
            journal.start(db, revision - 1);
        }
        journal.sequence += 1;
        let sequence = journal.sequence;
        journal.stats.bytes += bytes;
        journal.stats.entries += 1;
        let chain = journal.chains.get_mut(db).expect("chain exists");
        let first = chain.changes.is_empty().then_some(chain.id);
        chain.last = revision;
        chain.bytes += bytes;
        chain.changes.push_back(Change {
            sequence,
            changes,
            bytes,
        });
        if let Some(id) = first {
            let key = journal.order.remove(&id).expect("new chain");
            journal.order.insert(sequence, key);
        }
        journal.trim();
    }

    /// A replacement may reuse revisions for different rows. Fence snapshots
    /// taken before the replacement even when no reader had anchored this
    /// database yet. Existing anchors in other databases remain valid.
    pub(crate) fn forget(&self, db: &[u8]) {
        self.lock().forget(db);
    }

    pub(crate) fn at(&self, db: &[u8], revision: u64) -> Option<Arc<ChangeSet>> {
        let journal = self.lock();
        let chain = journal.chains.get(db)?;
        let offset = revision.checked_sub(chain.from)?.checked_sub(1)?;
        let change = chain.changes.get(usize::try_from(offset).ok()?)?;
        Some(change.changes.clone())
    }

    /// Forget every chain: the store was replaced wholesale.
    pub fn reset(&self) {
        let mut journal = self.lock();
        journal.chains.clear();
        journal.order.clear();
        journal.stats.entries = 0;
        journal.stats.bytes = 0;
        journal.epoch += 1;
    }

    /// A mark to take before capturing a snapshot, for
    /// [`ChangeJournal::anchor`].
    pub fn mark(&self) -> u64 {
        self.lock().epoch
    }

    /// Anchor an evaluation that read `db` at `revision` on a snapshot
    /// captured after `mark`: `None` when a chain broke since the mark
    /// or the chain does not reach that revision. A database with no
    /// chain yet starts one there: nothing was recorded for it since the
    /// mark, so no change since that revision is missing.
    pub fn anchor(&self, db: &[u8], mark: u64, revision: u64) -> Option<Anchor> {
        let mut journal = self.lock();
        if journal.epoch != mark || Chain::base_bytes(db) > journal.stats.budget {
            return None;
        }
        if !journal.chains.contains_key(db) {
            journal.start(db, revision);
            journal.trim();
        }
        let chain = &journal.chains[db];
        (chain.from <= revision && revision <= chain.last).then_some(Anchor {
            chain: chain.id,
            revision,
        })
    }

    /// The change sets of `db` after `anchor` through `revision`, when
    /// its chain still holds every one of them.
    pub fn since(&self, db: &[u8], anchor: Anchor, revision: u64) -> Option<Vec<Arc<ChangeSet>>> {
        let journal = self.lock();
        let chain = journal.chains.get(db)?;
        if chain.id != anchor.chain
            || anchor.revision < chain.from
            || revision > chain.last
            || revision < anchor.revision
        {
            return None;
        }
        Some(
            chain
                .changes
                .range((anchor.revision - chain.from) as usize..(revision - chain.from) as usize)
                .map(|entry| entry.changes.clone())
                .collect(),
        )
    }

    /// Whether nothing recorded for `db` after `anchor` through
    /// `revision` touches `certificate`; `false` when the chain cannot
    /// tell.
    pub fn unchanged(
        &self,
        db: &[u8],
        anchor: Anchor,
        revision: u64,
        certificate: &Certificate,
    ) -> bool {
        self.since(db, anchor, revision).is_some_and(|changes| {
            changes
                .iter()
                .all(|changes| !certificate.touched_by(changes))
        })
    }
}

/// This member's managed-key catalog changes, as a sequence: odd while
/// one is in flight (from before its apply transaction commits until
/// the member's crypto host serves the new catalog), even between
/// them. A reader takes a [`KeySequence::mark`] before its snapshot;
/// what it computed from a key holds only while the sequence is
/// [`KeySequence::settled`] at that mark, since a change in flight or
/// finished since may have served it the old catalog over state the
/// change already invalidated, or the reverse.
#[derive(Debug, Default)]
pub struct KeySequence {
    value: AtomicU64,
}

impl KeySequence {
    /// A mark to take before capturing a snapshot.
    pub fn mark(&self) -> u64 {
        self.value.load(Ordering::SeqCst)
    }

    /// A change begins: the sequence turns odd.
    pub fn begin(&self) {
        self.value.fetch_add(1, Ordering::SeqCst);
    }

    /// The change ends: the sequence turns even.
    pub fn end(&self) {
        self.value.fetch_add(1, Ordering::SeqCst);
    }

    /// Whether no change began since `mark`, which no change was in
    /// flight at.
    pub fn settled(&self, mark: u64) -> bool {
        mark.is_multiple_of(2) && self.mark() == mark
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::patch::{IndexWrite, RecordWrite};
    use crate::storage::keys::{encode_collection_range_dep, encode_derived_dep, encode_range_dep};

    fn patch(db: &[u8], records: &[(u32, &[u8])], indexes: Vec<IndexWrite>) -> Patch {
        Patch {
            failed: false,
            db: db.to_vec(),
            versions: Vec::new(),
            records: records
                .iter()
                .map(|(collection, key)| RecordWrite {
                    collection: *collection,
                    key: key.to_vec(),
                    value: None,
                })
                .collect(),
            indexes,
            derived: Vec::new(),
            drops: Vec::new(),
            receipts: Vec::new(),
            result: Vec::new(),
            expected_revision: None,
            base_revision: 0,
        }
    }

    fn changes(records: &[(u32, &[u8])]) -> Arc<ChangeSet> {
        Arc::new(ChangeSet::of_patch(&patch(b"db", records, Vec::new())).unwrap())
    }

    fn certificate(deps: Vec<Vec<u8>>) -> Certificate {
        let db = redb::Database::builder()
            .create_with_backend(redb::backends::InMemoryBackend::new())
            .unwrap();
        let store = crate::storage::GroupStore::from_database(db, None).unwrap();
        let read = store.begin_read().unwrap();
        Certificate::observe(&read, &Staged::default(), b"db", deps, None, 0).unwrap()
    }

    #[test]
    fn records_scans_and_ranges_decide_what_touches() {
        let record = certificate(vec![encode_record_dep(1, b"a").unwrap()]);
        assert!(record.touched_by(&changes(&[(1, b"a")])));
        assert!(!record.touched_by(&changes(&[(1, b"b")])));
        assert!(!record.touched_by(&changes(&[(2, b"a")])));
        assert!(!record.touched_by(&ChangeSet::none(b"db")));
        assert!(record.touched_by(&ChangeSet::everything(b"db")));

        let scan = certificate(vec![
            encode_collection_range_dep(3, &RangeDep::default()).unwrap(),
        ]);
        assert!(scan.touched_by(&changes(&[(3, b"anything")])));
        assert!(!scan.touched_by(&changes(&[(4, b"anything")])));

        let range = RangeDep {
            prefix: vec![b"red".to_vec()],
            ..RangeDep::default()
        };
        let indexed = certificate(vec![encode_range_dep(7, &range).unwrap()]);
        let entry = |index: u32, color: &[u8]| IndexWrite {
            index,
            components: vec![color.to_vec()],
            primary: b"k".to_vec(),
            present: true,
        };
        let touched = ChangeSet::of_patch(&patch(b"db", &[], vec![entry(7, b"red")])).unwrap();
        let elsewhere = ChangeSet::of_patch(&patch(b"db", &[], vec![entry(7, b"blue")])).unwrap();
        assert!(indexed.touched_by(&touched));
        assert!(!indexed.touched_by(&elsewhere));
    }

    #[test]
    fn markers_make_certificates_broad_or_polled() {
        let polled = certificate(vec![time_dep()]);
        assert_eq!(polled.validity(), Validity::Polled);
        assert!(!polled.is_broad());
        let volatile = certificate(vec![volatile_dep()]);
        assert!(volatile.is_broad());
        assert!(volatile.touched_by(&changes(&[(9, b"unrelated")])));
        let many = certificate(
            (0..=MAX_DEPENDENCIES as u32)
                .map(|n| encode_record_dep(1, &n.to_be_bytes()).unwrap())
                .collect(),
        );
        assert!(many.is_broad());
        // Transaction proofs count the prefix even after overflow.
        assert_eq!(many.dependencies(), MAX_DEPENDENCIES);
    }

    #[test]
    fn reads_stop_expanding_as_soon_as_the_pending_edges_exceed_the_limit() {
        let db = redb::Database::builder()
            .create_with_backend(redb::backends::InMemoryBackend::new())
            .unwrap();
        let store = crate::storage::GroupStore::from_database(db, None).unwrap();
        let read = store.begin_read().unwrap();
        let mut staged = Staged::default();
        let mut stage = |id, edges| {
            let key = encode_derived_key(b"db", id, b"null").unwrap();
            staged.stage_derived(key, Vec::new(), Some(edges));
            encode_derived_dep(id, b"null").unwrap()
        };
        let a = encode_record_dep(1, b"a").unwrap();
        let b = encode_record_dep(1, b"b").unwrap();
        let first = stage(1, vec![a.clone(), b.clone()]);
        let second = stage(2, vec![a.clone(), b]);
        let timed = stage(3, vec![a, time_dep()]);
        let observe = |deps, limit| {
            Certificate::observe_with_limit(&read, &staged, b"db", deps, None, 0, limit)
                .unwrap()
                .compact()
        };

        // The first expansion plus the queued second handle already
        // exceeds three. The second handle must remain unexpanded.
        let roots = vec![first.clone(), second];
        let over = observe(roots.clone(), 3);
        assert!(over.is_broad() && over.reads_keys());
        assert_eq!(over.validity(), Validity::Polled);
        let fits = observe(roots, 6);
        assert!(!fits.is_broad() && !fits.reads_keys());
        assert_eq!(fits.validity(), Validity::Stable);
        assert_eq!(fits.dependencies(), 2);

        // The marker scan covers both the queued work and the edge list
        // that did not fit. Plain records alone need neither wake.
        let markers = observe(vec![timed, keys_dep()], 2);
        assert!(markers.is_broad() && markers.reads_keys());
        assert_eq!(markers.validity(), Validity::Polled);
        let records = observe(vec![first], 2);
        assert!(records.is_broad() && !records.reads_keys());
        assert_eq!(records.validity(), Validity::Stable);
    }

    #[test]
    fn overflow_preserves_clock_and_key_wakes_without_polling_ordinary_records() {
        let records = (0..MAX_DEPENDENCIES as u32)
            .map(|n| encode_record_dep(1, &n.to_be_bytes()).unwrap())
            .collect::<Vec<_>>();
        let derived = encode_derived_dep(7, b"null").unwrap();
        for (tail, validity, reads_keys) in [
            (
                vec![encode_record_dep(1, b"other").unwrap()],
                Validity::Stable,
                false,
            ),
            (vec![time_dep()], Validity::Polled, false),
            (vec![keys_dep()], Validity::Stable, true),
            (vec![keys_dep(), time_dep()], Validity::Polled, true),
            (vec![derived.clone()], Validity::Polled, true),
        ] {
            let mut deps = records.clone();
            deps.extend(tail);
            let observed = certificate(deps);
            assert!(observed.is_broad());
            assert_eq!(observed.validity(), validity);
            assert_eq!(observed.reads_keys(), reads_keys);
        }
        // This instance was already expanded (its edge set is empty). Its
        // repeated handle does not hide any unvisited time or key dependency.
        let mut deps = vec![derived.clone()];
        deps.extend(records);
        deps.push(derived);
        let observed = certificate(deps);
        assert!(observed.is_broad());
        assert_eq!(observed.validity(), Validity::Stable);
        assert!(!observed.reads_keys());
    }

    #[test]
    fn module_markers_stay_out_of_certificates() {
        // The code version covers them: a query that only reached
        // another module, refused, observed nothing a commit can touch.
        let reached = certificate(vec![module_dep("app"), module_dep("board")]);
        assert!(reached.is_empty());
        assert_eq!(reached.bytes, 0);
        assert_ne!(module_dep("app"), module_dep("app2"));
        assert_ne!(module_dep("keys"), keys_dep());
    }

    #[test]
    fn declared_instants_bound_validity() {
        assert_eq!(Validity::declared(false, None, 10), Validity::Stable);
        assert_eq!(
            Validity::declared(false, Some(20.5), 10),
            Validity::Until(21)
        );
        assert_eq!(Validity::declared(true, Some(20.0), 10), Validity::Polled);
        // A declaration already past polls instead of spinning.
        assert_eq!(Validity::declared(false, Some(10.0), 10), Validity::Polled);
        assert!(Validity::Until(21).holds(10, 20));
        assert!(!Validity::Until(21).holds(10, 21));
        assert!(!Validity::Until(21).holds(10, 9));
        assert_eq!(Validity::Until(5).min(Validity::Stable), Validity::Until(5));
    }

    #[test]
    fn journals_validate_only_contiguous_unrelated_changes() {
        let journal = ChangeJournal::default();
        let mark = journal.mark();
        let anchor = journal.anchor(b"db", mark, 4).unwrap();
        journal.record(5, changes(&[(1, b"b")]));
        journal.record(6, changes(&[(1, b"c")]));
        let reads_a = certificate(vec![encode_record_dep(1, b"a").unwrap()]);
        let reads_c = certificate(vec![encode_record_dep(1, b"c").unwrap()]);
        assert!(journal.unchanged(b"db", anchor, 6, &reads_a));
        assert!(!journal.unchanged(b"db", anchor, 6, &reads_c));
        assert!(journal.unchanged(b"db", anchor, 5, &reads_c));
        // Past the newest recorded revision the journal cannot tell.
        assert!(!journal.unchanged(b"db", anchor, 7, &reads_a));
        // A revision that skips ahead breaks the chain.
        journal.record(9, changes(&[(1, b"z")]));
        assert!(!journal.unchanged(b"db", anchor, 9, &reads_a));
        let fresh = journal.anchor(b"db", journal.mark(), 8).unwrap();
        assert!(journal.unchanged(b"db", fresh, 9, &reads_a));
        // An anchor whose mark predates a break never anchors.
        let stale = journal.mark();
        journal.record(3, changes(&[]));
        assert!(journal.anchor(b"db", stale, 3).is_none());
    }

    #[test]
    fn forgetting_a_database_releases_its_journal_budget() {
        let journal = ChangeJournal::default();
        journal.record(5, changes(&[(1, b"x")]));
        journal.record(1, Arc::new(ChangeSet::none(b"other")));
        journal.forget(b"db");
        let inner = journal.lock();
        assert_eq!(inner.stats.entries, 1);
        assert_eq!(inner.stats.bytes, inner.chains[b"other".as_slice()].bytes);
        assert!(
            inner
                .order
                .values()
                .map(Vec::as_slice)
                .eq([b"other".as_slice()])
        );
    }

    #[test]
    fn journals_trim_old_changes_and_reset() {
        let journal = ChangeJournal::default();
        let anchor = journal.anchor(b"db", journal.mark(), 0).unwrap();
        let small = changes(&[(1, b"x")]);
        let budget = Chain::base_bytes(b"db") + 2 * small.journal_bytes();
        journal.set_budget(budget);
        for revision in 1..=3 {
            journal.record(revision, small.clone());
        }
        let reads = certificate(vec![encode_record_dep(2, b"y").unwrap()]);
        assert_eq!(
            journal.stats(),
            ChangeJournalStats {
                entries: 2,
                bytes: budget,
                budget
            }
        );
        // Only the first change aged out.
        assert!(!journal.unchanged(b"db", anchor, 2, &reads));
        let recent = journal.anchor(b"db", journal.mark(), 1).unwrap();
        assert!(journal.unchanged(b"db", recent, 3, &reads));
        journal.reset();
        assert!(!journal.unchanged(b"db", recent, 3, &reads));
        assert_eq!(journal.stats().bytes, 0);
        assert_eq!(journal.stats().budget, budget);
    }

    #[test]
    fn oversized_changes_break_only_their_own_chain() {
        let journal = ChangeJournal::default();
        let other = journal.anchor(b"other", journal.mark(), 0).unwrap();
        journal.record(1, changes(&[(1, b"x")]));
        let anchor = journal.anchor(b"db", journal.mark(), 1).unwrap();
        let budget = journal.stats().bytes;
        journal.set_budget(budget);
        let before = journal.mark();
        let large = vec![b'x'; budget];
        let index = IndexWrite {
            index: 1,
            components: vec![large.clone(), large.clone()],
            primary: large.clone(),
            present: true,
        };
        let wide = ChangeSet::of_patch(&patch(b"db", &[(1, &large)], vec![index])).unwrap();
        // Both record encodings, both components and the primary key.
        assert!(wide.journal_bytes() >= 5 * large.len());
        journal.record(2, Arc::new(wide));
        assert!(journal.anchor(b"db", before, 1).is_none());
        assert!(journal.since(b"db", anchor, 2).is_none());
        assert!(journal.since(b"other", other, 0).is_some());
        assert_eq!(journal.stats().entries, 0);
        journal.record(3, changes(&[(1, b"z")]));
        assert!(journal.since(b"db", anchor, 3).is_none());
        let next = journal.anchor(b"db", journal.mark(), 2).unwrap();
        assert_eq!(journal.since(b"db", next, 3).unwrap().len(), 1);
    }

    #[test]
    fn journal_charges_idle_anchors_and_can_be_disabled() {
        let journal = ChangeJournal::default();
        journal.set_budget(Chain::base_bytes(b"a"));
        let first = journal.anchor(b"a", journal.mark(), 7).unwrap();
        let second = journal.anchor(b"b", journal.mark(), 1).unwrap();
        assert!(journal.since(b"a", first, 7).is_none());
        assert!(journal.since(b"b", second, 1).is_some());
        assert_eq!(journal.stats().bytes, journal.stats().budget);
        journal.set_budget(0);
        journal.record(1, changes(&[]));
        assert_eq!(journal.stats().bytes, 0);
        assert!(journal.anchor(b"db", journal.mark(), 1).is_none());
        assert!(journal.since(b"b", second, 1).is_none());
    }
}
