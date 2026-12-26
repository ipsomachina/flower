//! Coalesce adjacent patch-only entries into bounded, durable commits.
//! Every entry is checked against the state left by its predecessors.
//! No callbacks or catalog changes are allowed in a replayable group.

use super::{
    Engine, FlowerError, SyncClient, WireEntry, WireWrite, batch_decode, check_remote_db,
    engine_err, receipts::Pending, record_position,
};
use flower_engine::{
    batch::{Applied, BatchItem, Head},
    placement::PlacementEffect,
    replication,
    storage::StagedWrite,
};
use std::{borrow::Borrow, collections::HashSet, io};

const MAX_ENTRIES: usize = 256;
const FLUSH_BYTES: usize = 4 << 20;

// Soft threshold on the retained prefix. A single entry may exceed it.
fn patch_bytes(write: &WireWrite) -> Option<usize> {
    match write {
        WireWrite::Patch { db, patch, .. } => Some(db.len() + patch.len()),
        WireWrite::MultiPatch { patches, .. } => Some(patches.len()),
        WireWrite::Batch { items, .. } => {
            items
                .iter()
                .try_fold(std::mem::size_of_val(items.as_slice()), |bytes, item| {
                    matches!(item, BatchItem::Patch { .. } | BatchItem::MultiPatch { .. })
                        .then(|| bytes + item.len())
                })
        }
        _ => None,
    }
}

impl SyncClient {
    pub(super) fn apply_entries<E: Borrow<WireEntry>>(
        &self,
        engine: &mut Engine,
        entries: impl ExactSizeIterator<Item = io::Result<E>>,
        adopt: &mut Option<u64>,
        covered: u64,
        batch_incarnation: u64,
    ) -> Result<(), FlowerError> {
        let pending = Pending::load(engine)?;
        pending.reconcile(engine)?;
        let count = entries.len();
        let mut group: Vec<E> = Vec::new();
        let mut bytes = 0;
        for (i, result) in entries.enumerate() {
            let size = result
                .as_ref()
                .ok()
                .and_then(|entry| patch_bytes(&entry.borrow().write));
            // Finish earlier patches before any control, mixed batch or I/O error.
            if size.is_none()
                && let Some(last) = group.last()
            {
                self.commit_group(engine, &group, &pending, adopt, last.borrow().index)?;
                group.clear();
                bytes = 0;
            }
            let entry = result.map_err(batch_decode)?;
            let last = i + 1 == count;
            let through = if last { covered } else { entry.borrow().index };
            if size.is_none() && !matches!(entry.borrow().write, WireWrite::Batch { .. }) {
                self.apply_control(engine, entry.borrow(), adopt, through, batch_incarnation)?;
                continue;
            }
            // Mixed batches always commit alone.
            bytes += size.unwrap_or(FLUSH_BYTES);
            group.push(entry);
            if last || group.len() == MAX_ENTRIES || bytes >= FLUSH_BYTES {
                self.commit_group(engine, &group, &pending, adopt, through)?;
                group.clear();
                bytes = 0;
            }
        }
        Ok(())
    }

    fn commit_group<E: Borrow<WireEntry>>(
        &self,
        engine: &mut Engine,
        entries: &[E],
        pending: &Pending,
        adopt: &mut Option<u64>,
        mut through: u64,
    ) -> Result<(), FlowerError> {
        let stage = |entries: &[E]| {
            let staged = engine
                .store()
                .begin_staged()
                .map_err(|e| (0, Box::new(engine_err(e))))?;
            let mut effects = Effects::default();
            for (i, entry) in entries.iter().enumerate() {
                effects
                    .stage(engine, &staged, entry.borrow(), pending)
                    .map_err(|error| (i, Box::new(error)))?;
            }
            Ok((staged, effects))
        };
        let mut rejected = None;
        let (staged, effects) = match stage(entries) {
            Ok(staged) => staged,
            Err((0, error)) => return Err(*error),
            Err((i, error)) => {
                // A failed entry may have partially modified the transaction.
                // Discard it, then stage the valid prefix once. Never retry
                // a failed or uncertain durable commit.
                through = entries[i - 1].borrow().index;
                rejected = Some(*error);
                stage(&entries[..i]).map_err(|(_, error)| *error)?
            }
        };
        record_position(staged.write(), through, adopt)?;
        let prepared = self.prepare_modules(&staged.read(), &effects.activated, None)?;
        let publish = |engine: &mut Engine| -> Result<(), FlowerError> {
            staged.commit().map_err(engine_err)?;
            for db in &effects.replicated {
                engine.set_replicated(db);
            }
            for db in &effects.dropped {
                engine.forget_database(db);
            }
            for db in &effects.activated {
                engine.set_replicated(db);
                engine.forget_modules(db);
            }
            for (module, runtime) in prepared {
                module.install(engine, runtime);
            }
            Ok(())
        };
        if effects.activated.is_empty() && effects.dropped.is_empty() {
            publish(engine)
        } else {
            engine.exclusive(publish)
        }?;
        rejected.map_or(Ok(()), Err)
    }
}

#[derive(Default)]
struct Effects {
    replicated: HashSet<Vec<u8>>,
    dropped: Vec<Vec<u8>>,
    activated: Vec<Vec<u8>>,
}

impl Effects {
    fn stage(
        &mut self,
        engine: &Engine,
        staged: &StagedWrite,
        entry: &WireEntry,
        pending: &Pending,
    ) -> Result<(), FlowerError> {
        let index = entry.index;
        let write = staged.write();
        let mut head = Head::Entry(index);
        let clock = replication::advance_expiry_clock(write, entry.write.proposed_ms())
            .map_err(engine_err)?;
        // A group contains only patches or one isolated batch. Register
        // each database on first use, before any subsequent entry reads it.
        let mut register = |db: &[u8]| -> Result<(), FlowerError> {
            if !self.replicated.contains(db) {
                check_remote_db(db)?;
                replication::register(write, db).map_err(engine_err)?;
                self.replicated.insert(db.to_vec());
            }
            Ok(())
        };
        match &entry.write {
            WireWrite::Patch { db, patch, .. } => {
                let checked =
                    Engine::check_patch_in(&staged.read(), patch, index).map_err(engine_err)?;
                if checked.patch.db != *db {
                    return Err(FlowerError::Decode("sync patch database mismatch".into()));
                }
                let outcome = engine
                    .commit_patch(write, &checked, index, clock)
                    .map_err(engine_err)?;
                register(db)?;
                pending
                    .patch(staged, &checked.patch, outcome.revision)
                    .map_err(engine_err)?;
            }
            WireWrite::MultiPatch { patches, .. } => {
                let checked = Engine::check_multi_patch_in(&staged.read(), patches, index)
                    .map_err(engine_err)?;
                let outcome = engine
                    .commit_multi(write, &checked, index, clock)
                    .map_err(engine_err)?;
                for (step, (db, revision)) in checked.patches.iter().zip(&outcome.revisions) {
                    register(db)?;
                    pending
                        .patch(staged, &step.patch, *revision)
                        .map_err(engine_err)?;
                }
            }
            WireWrite::Batch {
                items,
                follows,
                writer,
                seq,
                ..
            } => {
                if Head::read(&staged.read()).map_err(engine_err)? == *follows {
                    let applied = engine
                        .commit_batch_with(staged, items, index, clock, |item| {
                            pending.item(staged, item)
                        })
                        .map_err(engine_err)?;
                    for (input, item) in items.iter().zip(applied) {
                        replication::visit_registered(&item, &mut register)?;
                        match item {
                            Applied::Placement { db, effect, .. } => match effect {
                                PlacementEffect::Dropped => self.dropped.push(db),
                                PlacementEffect::Activated => self.activated.push(db),
                                PlacementEffect::None => {}
                            },
                            // Transaction participants are already registered.
                            Applied::Txn { revisions, .. } => {
                                if let BatchItem::Txn {
                                    command: flower_engine::txn::TxnCommand::Prepare { record },
                                } = input
                                {
                                    for target in &record.dbs {
                                        check_remote_db(target.db.as_bytes())?;
                                    }
                                }
                                for (db, _) in revisions {
                                    check_remote_db(&db)?;
                                }
                            }
                            _ => {}
                        }
                    }
                    head = Head::Batch {
                        writer: *writer,
                        seq: *seq,
                    };
                }
            }
            _ => unreachable!("only patches and batches use staged application"),
        }
        head.record(write).map_err(engine_err)
    }
}

#[cfg(test)]
mod tests;
