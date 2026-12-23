//! Offline transaction delivery and partition cutover for a single sealed cut.
//! All mutations are confined to disposable private images. Publication or
//! installation is allowed only after the whole pass succeeds.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use crate::driver::capture::RESTORE_THROUGH;
use flower_cluster::statemachine::StateMachine;
use flower_engine::batch::Head;
use flower_engine::catalog::{
    self, Catalog, GroupStatus, MovePhase, PartitionEntry, PartitionStatus,
};
use flower_engine::engine::Engine;
use flower_engine::placement::{self, Placement, PlacementCommand};
use flower_engine::storage::{
    GroupStore, ReadTxn, SnapshotTable,
    keys::{decode_record_suffix, encode_db},
    meta,
};
use flower_engine::txn::{self, CoordinatorRecord, Decision, ParticipantCommit, TxnCommand};
use flower_sdk::Failure;

use super::{GROUP_FILE, Replacement, path_for};

struct Group {
    uid: u64,
    engine: Engine,
    next_position: u64,
    clock: u64,
    source_index: u64,
}
type Groups = BTreeMap<String, Group>;

fn err<E: Into<Failure>>(e: E) -> String {
    let f = e.into();
    format!("{}: {}", f.code, f.message)
}

impl Group {
    fn open(uid: u64, file: &Path) -> Result<Self, String> {
        let store = GroupStore::open(file).map_err(err)?;
        let claimed = store
            .claim_contract(flower_cluster::compat::storage_contract())
            .map_err(err)?;
        flower_cluster::compat::check_store(file, claimed)?;
        let engine = Engine::new(store);
        let read = engine.store().begin_read().map_err(err)?;
        let mut next_position = 1;
        for db in StateMachine::replicated_databases_in(&read).map_err(err)? {
            next_position = next_position.max(
                read.meta_u64(&db, meta::APPLIED_LOG)
                    .map_err(err)?
                    .checked_add(1)
                    .ok_or("restore position overflow")?,
            );
        }
        let clock = StateMachine::expiry_clock_in(&read).map_err(err)?;
        let source_index = read.meta_u64(txn::TXN_DB, RESTORE_THROUGH).map_err(err)?;
        Ok(Self {
            source_index,
            uid,
            engine,
            next_position,
            clock,
        })
    }

    fn deliver(&mut self, command: TxnCommand) -> Result<(), String> {
        let staged = self.engine.store().begin_staged().map_err(err)?;
        let mut seen = BTreeSet::new();
        let (outcome, _) = self
            .engine
            .commit_txn(
                &staged,
                &command,
                self.next_position,
                self.clock,
                &mut |db| seen.insert(db.to_vec()),
            )
            .map_err(err)?;
        outcome.map_err(err)?;
        staged.commit().map_err(err)?;
        self.next_position = self
            .next_position
            .checked_add(1)
            .ok_or("restore position overflow")?;
        Ok(())
    }

    fn placement(&self, db: &str) -> Result<Option<Placement>, String> {
        let read = self.engine.store().begin_read().map_err(err)?;
        placement::read(&read, db.as_bytes()).map_err(err)
    }

    fn change_placement(&self, db: &str, change: PlacementCommand) -> Result<(), String> {
        let write = self.engine.store().begin_write().map_err(err)?;
        let (answer, _) =
            placement::apply(&write, db.as_bytes(), &change, self.next_position).map_err(err)?;
        answer.map_err(err)?;
        write.commit().map_err(err)?;
        StateMachine::register_database(self.engine.store(), db.as_bytes()).map_err(err)
    }
}

/// Read the root catalog and validate its exact identities and voting sets.
/// A group in a membership transition without a stable founding configuration
/// cannot be bootstrapped by this version.
fn validate_catalog(replacement: &Replacement, catalog: &Catalog) -> Result<(), String> {
    let mut available = replacement
        .groups
        .iter()
        .filter(|g| !g.group.is_root())
        .map(|g| (g.group.name.as_ref(), g))
        .collect::<BTreeMap<_, _>>();
    for entry in catalog
        .groups
        .values()
        .filter(|g| g.status != GroupStatus::Removed)
    {
        let layout = available
            .remove(entry.name.as_str())
            .ok_or_else(|| format!("missing catalog group {}", entry.name))?;
        let members = entry.members.iter().copied().collect();
        if entry.status != GroupStatus::Active
            || entry.uid != layout.group.uid
            || layout.voters != members
        {
            return Err(format!(
                "catalog UID, lifecycle or voters disagree for group {}",
                entry.name
            ));
        }
    }
    if !available.is_empty() {
        return Err("plan contains a group outside the catalog at the cut".into());
    }
    Ok(())
}

/// A tentative removal is rolled back when founding the replacement. Its
/// group must still exist. A sealed group with no matching root reservation
/// would be a cut through the middle of the wrong removal.
fn validate_receipt_drains(groups: &Groups, catalog: &Catalog) -> Result<(), String> {
    for entry in catalog.groups.values() {
        let reservation = entry.receipt_drain.as_ref();
        if let Some(proof) = reservation
            && (proof.uid != entry.uid
                || proof.revision == 0
                || proof.revision > catalog.revision
                || match entry.status {
                    GroupStatus::Removed => !entry.receipt_drain_proven(),
                    GroupStatus::Active => proof.terminal.is_some(),
                    _ => true,
                })
        {
            return Err(format!("invalid root receipt drain for {}", entry.name));
        }
        let Some(group) = groups.get(&entry.name) else {
            continue;
        };
        let read = group.engine.store().begin_read().map_err(err)?;
        let Some(bytes) = read
            .meta(txn::TXN_DB, txn::RECEIPT_DRAIN_ROW)
            .map_err(err)?
        else {
            continue;
        };
        let outcome: txn::DrainOutcome =
            serde_json::from_slice(&bytes).map_err(|_| "invalid group receipt drain")?;
        if outcome.uid != group.uid
            || outcome.revision == 0
            || outcome.revision > catalog.revision
            || outcome.position == 0
            || outcome.position > group.source_index
            || (outcome.refusal.is_none()
                && reservation.is_none_or(|r| r.revision != outcome.revision))
            || reservation.is_some_and(|r| outcome.revision > r.revision)
        {
            return Err(format!(
                "group {} receipt drain is outside the root reservation cut",
                entry.name
            ));
        }
    }
    Ok(())
}

fn settle_transaction(
    groups: &mut Groups,
    coordinator: &str,
    record: &CoordinatorRecord,
) -> Result<(), String> {
    let decision = record.decision.unwrap_or(Decision::Abort);
    if record
        .participants
        .first()
        .is_none_or(|p| p.group != coordinator || p.uid != groups[coordinator].uid)
    {
        return Err("coordinator record belongs to another group".into());
    }
    if record.decision.is_none() {
        groups
            .get_mut(coordinator)
            .unwrap()
            .deliver(TxnCommand::Decide {
                id: record.id.clone(),
                decision,
                results: Vec::new(),
                reason: Some("no durable decision at restore cut".into()),
                details: None,
                code: None,
            })?;
    }
    let mut finished = Vec::new();
    let mut commits = Vec::new();
    for p in &record.participants {
        let reported = record.finished.contains(&p.group);
        let Some(group) = groups.get_mut(&p.group).filter(|g| g.uid == p.uid) else {
            // A fully delivered participant can have been removed from the
            // catalog while another group still retains the retry receipt.
            if reported {
                continue;
            }
            return Err(format!("missing participant incarnation {}", p.group));
        };
        let read = group.engine.store().begin_read().map_err(err)?;
        let prepared = txn::prepared(&read, &record.id).map_err(err)?;
        let done = txn::tombstone(&read, &record.id).map_err(err)?;
        drop(read);
        if done.as_ref().is_some_and(|d| d.decision != decision) {
            return Err(format!(
                "participant {} has a different decision at the cut",
                p.group
            ));
        }
        if let Some(prep) = prepared.as_ref()
            && (reported
                || prep.coordinator != coordinator
                || prep.coordinator_uid != record.participants[0].uid
                || prep.dbs != p.dbs
                || done.is_some())
        {
            return Err(format!(
                "participant {} has inconsistent preparation evidence",
                p.group
            ));
        }
        if reported {
            if decision == Decision::Commit {
                let proof = record
                    .commits
                    .iter()
                    .find(|c| c.group == p.group)
                    .ok_or_else(|| format!("missing finish position for {}", p.group))?;
                if let Some(done) = &done {
                    if done.position != proof.position || done.revisions != proof.revisions {
                        return Err(format!("finish evidence disagrees for {}", p.group));
                    }
                } else if !proof.inherited
                    && (proof.position == 0 || proof.position > group.source_index)
                {
                    return Err(format!(
                        "participant {} has not reached its recorded finish",
                        p.group
                    ));
                }
            }
            // The one-hour tombstone window is shorter than the coordinator
            // receipt window. Its absence alone cannot invalidate that receipt.
            continue;
        }
        group.deliver(TxnCommand::Finish {
            id: record.id.clone(),
            decision,
        })?;
        let read = group.engine.store().begin_read().map_err(err)?;
        let tombstone = txn::tombstone(&read, &record.id)
            .map_err(err)?
            .ok_or("missing finish tombstone")?;
        if decision == Decision::Commit {
            commits.push(ParticipantCommit {
                inherited: false,
                group: p.group.clone(),
                position: tombstone.position,
                revisions: tombstone.revisions,
            });
        }
        finished.push(p.group.clone());
    }
    if !record.complete {
        groups
            .get_mut(coordinator)
            .unwrap()
            .deliver(TxnCommand::Finished {
                id: record.id.clone(),
                groups: finished,
                commits,
            })?;
    }
    Ok(())
}

fn settle_partition(groups: &Groups, p: &PartitionEntry) -> Result<(), String> {
    let group = |name: &str| {
        groups
            .get(name)
            .ok_or_else(|| format!("partition {} references unknown group {name}", p.name))
    };
    if p.status == PartitionStatus::Retired {
        // The last owner may already have left the deployment or its name
        // may denote a new group. No retained group may serve this name.
        for image in groups.values() {
            if let Some(held) = image.placement(&p.name)?
                && !matches!(held, Placement::Retired { .. })
            {
                return Err(format!(
                    "retired partition {} is still present in an active image",
                    p.name
                ));
            }
        }
        return Ok(());
    }
    let owner = group(&p.owner)?;
    if let Some(m) = &p.movement {
        let source = group(&m.source)?;
        let destination = group(&m.destination)?;
        if p.status != PartitionStatus::Moving
            || m.partition != p.name
            || m.source == m.destination
            || m.source_epoch.checked_add(1) != Some(m.epoch)
            || m.group_uids
                .as_ref()
                .is_some_and(|ids| ids.source != source.uid || ids.destination != destination.uid)
        {
            return Err(format!(
                "invalid identities or transfer epoch for move {}",
                m.op
            ));
        }
        let op = m.op.clone();
        let post = matches!(m.phase, MovePhase::Activating | MovePhase::Retiring);
        if post {
            if p.owner != m.destination || p.epoch != m.epoch {
                return Err("invalid catalog cutover epoch or owner".into());
            }
            destination.change_placement(
                &p.name,
                PlacementCommand::Activate {
                    epoch: m.epoch,
                    op: op.clone(),
                },
            )?;
            source.change_placement(
                &p.name,
                PlacementCommand::Retire {
                    epoch: m.source_epoch,
                    op,
                    to: m.destination.clone(),
                },
            )?;
        } else {
            let abort_epoch = m.epoch.checked_add(1).ok_or("move abort epoch overflow")?;
            let catalog_epoch = if m.phase == MovePhase::Abandoning {
                abort_epoch
            } else {
                m.source_epoch
            };
            if p.owner != m.source || p.epoch != catalog_epoch || m.phase.finished() {
                return Err("invalid source or epoch before catalog cutover".into());
            }
            let held = source.placement(&p.name)?;
            if held != Some(Placement::Active { epoch: p.epoch }) {
                // A thaw reaches the source before root records Abandoning.
                let thawed = m.phase == MovePhase::Aborting
                    && held == Some(Placement::Active { epoch: abort_epoch });
                source.change_placement(
                    &p.name,
                    PlacementCommand::Thaw {
                        epoch: if thawed { abort_epoch } else { m.source_epoch },
                        op: op.clone(),
                        next: p.epoch,
                    },
                )?;
            }
            let import_matches = match destination.placement(&p.name)? {
                None => true,
                Some(Placement::Retired {
                    epoch,
                    op: by,
                    moved_to,
                }) => {
                    epoch < m.epoch
                        || (m.phase == MovePhase::Abandoning
                            && epoch == m.epoch
                            && by == op
                            && moved_to.as_deref() == Some(m.source.as_str()))
                }
                Some(
                    Placement::Importing {
                        epoch,
                        op: by,
                        source,
                        ..
                    }
                    | Placement::Copied {
                        epoch,
                        op: by,
                        source,
                        ..
                    }
                    | Placement::Staged {
                        epoch,
                        op: by,
                        source,
                        ..
                    },
                ) => epoch == m.epoch && by == op && source == m.source,
                _ => false,
            };
            if !import_matches {
                return Err(format!(
                    "destination image does not match pending move {}",
                    m.op
                ));
            }
            destination.change_placement(
                &p.name,
                PlacementCommand::Abandon {
                    // New moves start at the catalog epoch plus one. The old
                    // deployment cannot send requests into this Raft history.
                    epoch: p.epoch,
                    op,
                    source: m.source.clone(),
                },
            )?;
        }
        let write = groups["root"].engine.store().begin_write().map_err(err)?;
        catalog::settle_restored_move(&write, &p.name).map_err(err)?;
        write.commit().map_err(err)?;
    }
    match p.status {
        PartitionStatus::Creating | PartitionStatus::Retiring => {
            return Err(format!(
                "partition {} needs a creation/retirement boundary",
                p.name
            ));
        }
        PartitionStatus::Active | PartitionStatus::Moving
            if owner.placement(&p.name)? != Some(Placement::Active { epoch: p.epoch }) =>
        {
            return Err(format!(
                "missing authoritative data at epoch {} for {}",
                p.epoch, p.name
            ));
        }
        _ => {}
    }
    for (name, other) in groups {
        if *name != p.owner
            && matches!(
                other.placement(&p.name)?,
                Some(
                    Placement::Active { .. }
                        | Placement::Frozen { .. }
                        | Placement::Importing { .. }
                        | Placement::Copied { .. }
                        | Placement::Staged { .. }
                )
            )
        {
            return Err(format!("unexpected placement of {} in {name}", p.name));
        }
    }
    Ok(())
}

/// Page the control database separately from its payload databases. A page
/// of eight records bounds resident prepared patch bodies; the coordinator
/// for a tombstone may be on any retained group.
fn visit_controls(
    read: &ReadTxn,
    mut visit: impl FnMut(&[u8], &[u8]) -> Result<(), String>,
) -> Result<(), String> {
    let scope = encode_db(txn::TXN_DB).map_err(err)?;
    let mut after = None;
    loop {
        let page = read
            .scan_db_raw_page(SnapshotTable::Meta, txn::TXN_DB, after.as_deref(), 8)
            .map_err(err)?;
        let Some((last, _)) = page.last() else {
            return Ok(());
        };
        after = Some(last.clone());
        for (key, value) in page {
            let name = decode_record_suffix(&key, scope.len()).map_err(err)?;
            visit(&name, &value)?;
        }
    }
}

fn lookup(groups: &Groups, coord: &str, id: &str) -> Result<Option<CoordinatorRecord>, String> {
    let Some(group) = groups.get(coord) else {
        return Ok(None);
    };
    let read = group.engine.store().begin_read().map_err(err)?;
    txn::coordinator(&read, id).map_err(err)
}

fn receipt_scope<'a>(
    receipt: &'a CoordinatorRecord,
    key: &str,
) -> Result<(&'a str, Vec<u8>), String> {
    let first = receipt
        .participants
        .first()
        .and_then(|p| p.dbs.iter().find(|db| db.steps.contains(&0)))
        .ok_or("restore receipt lacks its first database at the coordinator")?;
    let key = flower_engine::hex::decode(key).ok_or("invalid restore caller key")?;
    Ok((&first.db, key))
}

fn check_controls(groups: &Groups, name: &str, catalog: &Catalog) -> Result<(), String> {
    let group = &groups[name];
    let read = group.engine.store().begin_read().map_err(err)?;
    let mut index_cleanup = None;
    visit_controls(&read, |key, value| {
        if key.starts_with(txn::RESTORED_RECEIPTS) {
            let receipt: CoordinatorRecord =
                serde_json::from_slice(value).map_err(|_| "invalid restore receipt")?;
            let caller_key = receipt.key.as_deref().ok_or("unkeyed restore receipt")?;
            let (db, raw_key) = receipt_scope(&receipt, caller_key)?;
            if name != "root"
                || !receipt.complete
                || key != flower_cluster::txn::restored_receipt_key(db.as_bytes(), &raw_key)
            {
                return Err("misplaced or unfinished restore receipt".into());
            }
            let coordinator = &receipt.participants[0];
            if let Some(owner) = groups
                .get(&coordinator.group)
                .filter(|g| g.uid == coordinator.uid)
            {
                let read = owner.engine.store().begin_read().map_err(err)?;
                if txn::coordinator(&read, &receipt.id)
                    .map_err(err)?
                    .is_some_and(|r| r.key == receipt.key)
                {
                    return Ok(());
                }
            } else if !catalog
                .groups
                .get(&coordinator.group)
                .is_some_and(|g| g.uid == coordinator.uid && g.receipt_drain_proven())
            {
                return Err("cannot verify the inherited receipt's coordinator".into());
            }
            // Replicated collection or a certified drain released this binding.
            // A later transaction may reuse the key locally or at another group.
            let write = match &index_cleanup {
                Some(write) => write,
                None => index_cleanup.insert(group.engine.store().begin_write().map_err(err)?),
            };
            write.delete_meta(txn::TXN_DB, key).map_err(err)?;
        }
        if let Some(stored_key) = key.strip_prefix(b"txn_key\0") {
            let txid =
                std::str::from_utf8(value).map_err(|_| "invalid retry receipt transaction ID")?;
            if txn::coordinator(&read, txid)
                .map_err(err)?
                .is_none_or(|r| r.key.as_deref().map(str::as_bytes) != Some(stored_key))
            {
                return Err(format!(
                    "group {name} has a retry key without its matching decision record"
                ));
            }
        }
        if let Some(id) = key.strip_prefix(b"txn_prep\0") {
            let p: txn::PreparedRecord =
                serde_json::from_slice(value).map_err(|_| "invalid prepared record")?;
            if id != p.id.as_bytes()
                || lookup(groups, &p.coordinator, &p.id)?.is_none_or(|r| {
                    !r.participants
                        .iter()
                        .any(|part| part.group == name && part.uid == group.uid)
                })
            {
                return Err(format!(
                    "group {name} has a preparation outside its coordinator cut"
                ));
            }
            for db in &p.dbs {
                if txn::read_lock_holder(&read, db.db.as_bytes())
                    .map_err(err)?
                    .as_deref()
                    != Some(&p.id)
                {
                    return Err(format!(
                        "group {name} has a prepared database without its lock"
                    ));
                }
            }
        }
        if let Some(id) = key.strip_prefix(b"txn_done\0") {
            let id = std::str::from_utf8(id).map_err(|_| "invalid tombstone ID")?;
            let done: txn::Tombstone =
                serde_json::from_slice(value).map_err(|_| "invalid tombstone")?;
            let mut found = false;
            for coord in groups.keys() {
                if let Some(r) = lookup(groups, coord, id)? {
                    if found
                        || r.decision != Some(done.decision)
                        || !r
                            .participants
                            .iter()
                            .any(|p| p.group == name && p.uid == group.uid)
                    {
                        return Err(format!("group {name} has contradictory finish evidence"));
                    }
                    found = true;
                }
            }
            // A participant can abort a delayed preparation after the coordinator
            // collected its record. Its tombstone rejects retries and applies no data.
            if !found && done.decision == Decision::Commit {
                return Err(format!(
                    "group {name} has a finish outside its coordinator cut"
                ));
            }
        }
        Ok(())
    })?;
    if let Some(write) = index_cleanup {
        write.commit().map_err(err)?;
    }
    Ok(())
}

/// Bind complete replies to their first logical database, independently of
/// where the restored catalog routes it or how many groups the steps now use.
/// Only root holds the redundant index, inside its private control database.
fn index_replies(groups: &Groups, catalog: &Catalog) -> Result<(), String> {
    use flower_cluster::txn::{restored_receipt_key, restored_until};
    let root = &groups["root"];
    let write = root.engine.store().begin_write().map_err(err)?;
    let mut latest = 0;
    for group in groups.values() {
        let read = group.engine.store().begin_read().map_err(err)?;
        visit_controls(&read, |row, value| {
            if !row.starts_with(b"txn_coord\0") {
                return Ok(());
            }
            let receipt: CoordinatorRecord =
                serde_json::from_slice(value).map_err(|_| "invalid restore receipt")?;
            if !receipt.complete {
                return Err("cannot index an undecided receipt".into());
            }
            let Some(caller_key) = receipt.key.as_deref() else {
                return Ok(());
            };
            let (db, key) = receipt_scope(&receipt, caller_key)?;
            let address = restored_receipt_key(db.as_bytes(), &key);
            // Local multi-database transactions retain the ordinary caller
            // key in their first business database. A source may have accepted
            // two outcomes across a route change. Independent proposal clocks
            // cannot prove that a retained local reply and 2PC reply are disjoint.
            let placement = catalog.partitions.get(db);
            let owner = placement.map_or("root", |p| p.owner.as_str());
            if !placement.is_some_and(|p| p.status == PartitionStatus::Retired)
                && let Some(owner) = groups.get(owner)
            {
                let read = owner.engine.store().begin_read().map_err(err)?;
                let identity = flower_engine::retry::unscoped_identity_key(&key);
                if let Some(bytes) = read.get_receipt(db.as_bytes(), &identity).map_err(err)?
                    && flower_engine::retry::Receipt::decode(&bytes)
                        .map_err(err)?
                        .result
                        .is_some()
                {
                    return Err("caller key identifies retained local and distributed outcomes for the same database".into());
                }
            }
            // Keep the persisted deadline bound for image compatibility. Zero identifies an empty index.
            latest = latest.max(restored_until(&receipt));
            if let Some(old) = write.meta(txn::TXN_DB, &address).map_err(err)? {
                if old == value {
                    return Ok(());
                }
                let known: CoordinatorRecord =
                    serde_json::from_slice(&old).map_err(|_| "invalid indexed receipt")?;
                if known.id != receipt.id {
                    return Err(
                        "caller key identifies two retained outcomes for the same database".into(),
                    );
                }
            }
            write.set_meta(txn::TXN_DB, &address, value).map_err(err)?;
            Ok(())
        })?;
    }
    // A replacement may retire a group that covered a previous deployment's
    // ownership epochs. The new immutable index includes every retained reply
    // at this cut. Subsequent moves still require their own native lookups.
    let mut floors: BTreeMap<String, u64> = write
        .meta(txn::TXN_DB, txn::RESTORED_RECEIPT_FLOORS)
        .map_err(err)?
        .map(|bytes| serde_json::from_slice(&bytes))
        .transpose()
        .map_err(|e| e.to_string())?
        .unwrap_or_default();
    if floors.iter().any(|(db, &floor)| {
        floor == 0 || catalog.partitions.get(db).is_none_or(|p| p.epoch < floor)
    }) {
        return Err("invalid restored receipt ownership epoch".into());
    }
    for p in catalog
        .partitions
        .values()
        .filter(|p| p.status != PartitionStatus::Retired && p.epoch > 1)
    {
        let floor = floors.get(&p.name).copied().unwrap_or(1);
        flower_cluster::txn::previous_owners(catalog, &p.name, floor)?;
        floors.insert(p.name.clone(), p.epoch);
    }
    write
        .set_meta(
            txn::TXN_DB,
            txn::RESTORED_RECEIPT_FLOORS,
            &serde_json::to_vec(&floors).map_err(|e| e.to_string())?,
        )
        .map_err(err)?;
    write
        .set_meta_u64(txn::TXN_DB, txn::RESTORED_UNTIL, latest)
        .map_err(err)?;
    write.commit().map_err(err)
}

/// Finalize private images reconstructed to a proven consistent cut. Deliver
/// exactly the decision at that cut, clear prepared locks and normalize move
/// ownership. Open fresh Raft histories only after all checks have succeeded.
/// On error discard the private images and rematerialize from the same plan.
pub fn finalize(replacement: &Replacement, images: &Path) -> Result<(), String> {
    replacement.validate()?;
    let mut groups = Groups::new();
    for layout in &replacement.groups {
        let file = path_for(images, &layout.group).join(GROUP_FILE);
        groups.insert(
            layout.group.name.to_string(),
            Group::open(layout.group.uid, &file)?,
        );
    }
    let catalog =
        Catalog::read(&groups["root"].engine.store().begin_read().map_err(err)?).map_err(err)?;
    validate_catalog(replacement, &catalog)?;
    validate_receipt_drains(&groups, &catalog)?;
    let names = groups.keys().cloned().collect::<Vec<_>>();
    for name in &names {
        check_controls(&groups, name, &catalog)?;
    }
    for name in names {
        let read = groups[&name].engine.store().begin_read().map_err(err)?;
        visit_controls(&read, |key, value| {
            if let Some(id) = key.strip_prefix(b"txn_coord\0") {
                let rec: CoordinatorRecord =
                    serde_json::from_slice(value).map_err(|_| "invalid coordinator record")?;
                if rec.id.as_bytes() != id {
                    return Err("coordinator record ID mismatch".into());
                }
                if let Some(key) = &rec.key
                    && txn::by_key(&read, key)
                        .map_err(err)?
                        .is_none_or(|r| r.id != rec.id)
                {
                    return Err(format!(
                        "group {name} is missing the retry key for a decision"
                    ));
                }
                for other in groups.keys().filter(|other| *other != &name) {
                    if lookup(&groups, other, &rec.id)?.is_some() {
                        return Err("ambiguous transaction coordinator".into());
                    }
                }
                settle_transaction(&mut groups, &name, &rec)?;
            }
            Ok(())
        })?;
    }
    for p in catalog.partitions.values() {
        settle_partition(&groups, p)?;
    }
    index_replies(&groups, &catalog)?;
    let origin = replacement.origin()?;
    for (name, group) in groups {
        let read = group.engine.store().begin_read().map_err(err)?;
        for db in StateMachine::replicated_databases_in(&read).map_err(err)? {
            if txn::is_locked(&read, &db).map_err(err)? {
                return Err(format!("orphaned transaction lock in {name}"));
            }
            if placement::read(&read, &db).map_err(err)?.is_some()
                && std::str::from_utf8(&db)
                    .ok()
                    .is_none_or(|db| !catalog.partitions.contains_key(db))
            {
                return Err(format!(
                    "group {name} has a placement absent from the root catalog"
                ));
            }
        }
        let write = group.engine.store().begin_write().map_err(err)?;
        visit_controls(&read, |key, _| {
            if let Some(id) = key.strip_prefix(b"txn_coord\0") {
                let id = std::str::from_utf8(id).map_err(|_| "invalid inherited receipt ID")?;
                txn::inherit_receipt(&write, id).map_err(err)?;
            }
            Ok(())
        })?;
        write
            .delete_meta(txn::TXN_DB, RESTORE_THROUGH)
            .map_err(err)?;
        write
            .delete_meta(txn::TXN_DB, txn::RESTORE_OPEN)
            .map_err(err)?;
        write
            .delete_meta(txn::TXN_DB, txn::RECEIPT_DRAIN_ROW)
            .map_err(err)?;
        if name == "root" {
            catalog::reset_receipt_drains(&write, &catalog).map_err(err)?;
        }
        let group_origin =
            flower_cluster::group::GroupId::new(&name, group.uid)?.restore_origin(origin);
        write
            .set_meta(
                txn::TXN_DB,
                flower_cluster::group::RESTORE_ORIGIN,
                &group_origin,
            )
            .map_err(err)?;
        StateMachine::restart_history(&write).map_err(err)?;
        Head::Entry(0).record(&write).map_err(err)?;
        write.commit().map_err(err)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "finalize_tests.rs"]
mod tests;
