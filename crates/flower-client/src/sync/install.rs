//! An image is its own transaction. Check the last byte before publishing
//! any view. Only runtime loading needs a durable continuation, since it
//! can fail independently of installing the rows.

use std::collections::HashSet;
use std::io::{self, BufRead};

use flower_engine::engine::Engine;
use flower_engine::error::Error;
use flower_engine::replication;
use flower_engine::snapshot::{apply_group_snapshot_in, transport};
use flower_engine::storage::{ReadTxn, StagedWrite, WriteTxn, meta};

use super::{
    CLUSTER_DB, FlowerError, ReloadError, SYNC_DB, SYNC_INCARNATION, SyncClient, engine_err,
    read_position, receipts::Pending, record_position, sync_decode,
};

const SYNC_INSTALL: &[u8] = b"install";
// Device-local. A device exactly at the upgrade boundary can receive a
// delta without ever installing the upgraded group's snapshot.
const CHECKED_INDEXES: &[u8] = b"wire11_indexes";
/// Index and incarnation (big-endian u64 each), then this tag and the
/// list of installed database names. Older journals carry the full
/// binary image in place of the tag and names.
const RELOAD: &[u8] = b"FLREADY1";

fn header(journal: &[u8]) -> Result<(u64, u64, &[u8]), FlowerError> {
    let truncated = || FlowerError::Decode("truncated snapshot journal".into());
    let (index, rest) = journal.split_first_chunk().ok_or_else(truncated)?;
    let (adopt, bytes) = rest.split_first_chunk().ok_or_else(truncated)?;
    Ok((
        u64::from_be_bytes(*index),
        u64::from_be_bytes(*adopt),
        bytes,
    ))
}

fn journal_error(error: serde_json::Error) -> FlowerError {
    FlowerError::Decode(format!("snapshot journal: {error}"))
}

// A damaged journal can be replaced. Storage and I/O failures must stop
// the pull instead of being mistaken for corrupt snapshot bytes.
fn image_error(error: Error) -> FlowerError {
    match error {
        Error::Corrupt(_) => sync_decode(io::Error::other(error)),
        _ => engine_err(error),
    }
}

fn check_names(dbs: &[Vec<u8>]) -> Result<HashSet<&[u8]>, FlowerError> {
    let mut seen = HashSet::with_capacity(dbs.len());
    for db in dbs {
        super::check_remote_db(db)?;
        if !seen.insert(db.as_slice()) {
            return Err(FlowerError::Decode("invalid snapshot database list".into()));
        }
    }
    Ok(seen)
}

fn check_image(read: &ReadTxn, names: &HashSet<&[u8]>, adopt: u64) -> Result<(), FlowerError> {
    // Establishing a history labels every name in this registry.
    if names.contains(CLUSTER_DB) {
        for db in replication::registered(read).map_err(image_error)? {
            if db == CLUSTER_DB || !names.contains(db.as_slice()) {
                return Err(FlowerError::Decode("invalid snapshot registry".into()));
            }
        }
    }
    let expected = if adopt != 0 {
        adopt
    } else {
        read.meta_u64(SYNC_DB, SYNC_INCARNATION)
            .map_err(engine_err)?
    };
    // An older image may predate the first incarnation entry. Check
    // every existing label before registration can overwrite any of them.
    for db in names {
        let actual = read
            .meta_u64(db, meta::HISTORY_INCARNATION)
            .map_err(image_error)?;
        if actual != 0 && actual != expected {
            return Err(FlowerError::Decode("snapshot incarnation mismatch".into()));
        }
    }
    Ok(())
}

fn check_legacy_indexes(read: &ReadTxn, dbs: &[Vec<u8>]) -> Result<(), FlowerError> {
    for db in dbs {
        // An import may have received its manifest but not the code or
        // records yet. Wire 11 requires the group to finish it on wire 10.
        if !matches!(
            flower_engine::placement::read(read, db).map_err(image_error)?,
            Some(flower_engine::placement::Placement::Importing { .. })
        ) {
            flower_engine::staging::check_indexes(read, db).map_err(image_error)?;
        }
    }
    Ok(())
}

impl SyncClient {
    pub(super) async fn position_for_pull(
        &self,
        mut engine: tokio::sync::OwnedMutexGuard<Engine>,
    ) -> Result<u64, FlowerError> {
        let read = engine.store().begin_read().map_err(engine_err)?;
        if read
            .with_meta(SYNC_DB, SYNC_INSTALL, |_| ())
            .map_err(engine_err)?
            .is_none()
        {
            return read.meta_u64(SYNC_DB, super::SYNC_POS).map_err(engine_err);
        }
        // Replaying a binary image or rebuilding a runtime can block.
        drop(read);
        let client = self.clone();
        tokio::task::spawn_blocking(move || {
            client.resume_install(&mut engine, true)?;
            read_position(&engine)
        })
        .await
        .map_err(|e| FlowerError::Engine(e.to_string()))?
    }

    /// The position survives a clean restart, the in-memory catalog does
    /// not. Restore it on the first delta, including an empty catch-up.
    pub(super) fn restore_catalog(
        &self,
        engine: &mut Engine,
        position: u64,
    ) -> Result<(), FlowerError> {
        use std::sync::atomic::Ordering;
        // Clones share both this flag and the device mutex.
        if self.restored.load(Ordering::Relaxed) {
            return Ok(());
        }
        if position != 0 {
            let read = engine.store().begin_read().map_err(engine_err)?;
            let dbs = replication::registered(&read).map_err(engine_err)?;
            check_names(&dbs)?;
            if read
                .meta(SYNC_DB, CHECKED_INDEXES)
                .map_err(engine_err)?
                .is_none()
            {
                check_legacy_indexes(&read, &dbs)?;
                let write = engine.store().begin_write().map_err(engine_err)?;
                write
                    .set_meta(SYNC_DB, CHECKED_INDEXES, b"1")
                    .map_err(engine_err)?;
                write.commit().map_err(engine_err)?;
            }
            let modules = self.prepare_modules(&read, &dbs, Some(engine))?;
            engine.exclusive(|engine| {
                for db in dbs {
                    engine.set_replicated(&db);
                }
                for (module, runtime) in modules {
                    module.install(engine, runtime);
                }
            });
        }
        self.restored.store(true, Ordering::Relaxed);
        Ok(())
    }

    pub(super) fn pending_install(engine: &Engine) -> Result<Option<(u64, u64)>, FlowerError> {
        let read = engine.store().begin_read().map_err(engine_err)?;
        read.with_meta(SYNC_DB, SYNC_INSTALL, |journal| {
            header(journal).map(|(index, adopt, _)| (index, adopt))
        })
        .map_err(engine_err)?
        .transpose()
    }

    pub(super) fn install_image(
        &self,
        engine: &mut Engine,
        index: u64,
        adopt: u64,
        image: impl BufRead,
        legacy: bool,
    ) -> Result<(), ReloadError> {
        let staged = engine.store().begin_staged().map_err(engine_err)?;
        let views = transport::visit_from(image, index, |meta, payload| {
            apply_group_snapshot_in(staged.write(), meta, payload, index).map_err(io::Error::other)
        })
        .map_err(|error| match error.downcast::<Error>() {
            Ok(error) => image_error(error),
            Err(error) => sync_decode(error),
        })?;
        let dbs = views.into_iter().map(|view| view.db).collect::<Vec<_>>();
        if legacy {
            check_names(&dbs)?;
            check_legacy_indexes(&staged.read(), &dbs)?;
        }
        self.publish(engine, Some(staged), index, adopt, &dbs)
    }

    /// A fresh image has staged rows. A reload has already committed
    /// them, so retry its builder on a pinned read before taking a writer.
    fn publish(
        &self,
        engine: &mut Engine,
        staged: Option<StagedWrite>,
        index: u64,
        adopt: u64,
        dbs: &[Vec<u8>],
    ) -> Result<(), ReloadError> {
        let names = check_names(dbs)?;
        let mut removed = Vec::new();
        if let Some(staged) = &staged
            && names.contains(CLUSTER_DB)
        {
            // The snapshot replaces the group registry. Read the old one
            // before commit so an unlabelled device adopting a history
            // cannot keep serving databases absent from the new group.
            let old = engine.store().begin_read().map_err(engine_err)?;
            for db in replication::registered(&old).map_err(engine_err)? {
                if !names.contains(db.as_slice()) {
                    super::check_remote_db(&db)?;
                    staged.write().clear_database(&db).map_err(engine_err)?;
                    removed.push(db);
                }
            }
        }
        let prepare = |read: &ReadTxn| {
            check_image(read, &names, adopt)?;
            self.prepare_modules(read, dbs, None)
        };
        // Builders may consult the old catalog. A failed retry leaves
        // the existing marker untouched and needs no write transaction.
        let (staged, modules) = match staged {
            Some(staged) => {
                let modules = prepare(&staged.read());
                (staged, modules)
            }
            None => {
                let read = engine.store().begin_read().map_err(engine_err)?;
                let modules = prepare(&read)?;
                (
                    engine.store().begin_staged().map_err(engine_err)?,
                    Ok(modules),
                )
            }
        };
        match modules {
            Ok(_) => Self::finish_install(staged.write(), index, adopt, dbs)?,
            Err(error @ ReloadError::Invalid(_)) => return Err(error),
            Err(ReloadError::Builder(_)) => {
                let mut marker = index.to_be_bytes().to_vec();
                marker.extend_from_slice(&adopt.to_be_bytes());
                marker.extend_from_slice(RELOAD);
                serde_json::to_writer(&mut marker, dbs).map_err(journal_error)?;
                staged
                    .write()
                    .set_meta(SYNC_DB, SYNC_INSTALL, &marker)
                    .map_err(engine_err)?;
            }
        }
        // Even a failed reload publishes verified rows. A replacement image
        // can arrive after retention has collected their receipts.
        Pending::install(engine, &staged)?;
        engine.exclusive(|engine| {
            staged.commit().map_err(engine_err)?;
            for db in removed {
                engine.forget_database(&db);
            }
            for db in dbs {
                engine.forget_database(db);
                if db != CLUSTER_DB {
                    engine.set_replicated(db);
                }
            }
            for (module, runtime) in modules? {
                module.install(engine, runtime);
            }
            Ok(())
        })
    }

    pub(super) fn resume_install(
        &self,
        engine: &mut Engine,
        before_pull: bool,
    ) -> Result<(), FlowerError> {
        let read = engine.store().begin_read().map_err(engine_err)?;
        // Even a pre-upgrade journal may be a whole image. Borrow it
        // from the old transaction while replacing it in the new one.
        read.with_meta(SYNC_DB, SYNC_INSTALL, |bytes| {
            self.resume_journal(engine, bytes, before_pull)
        })
        .map_err(engine_err)?
        .transpose()?;
        Ok(())
    }

    fn resume_journal(
        &self,
        engine: &mut Engine,
        journal: &[u8],
        before_pull: bool,
    ) -> Result<(), FlowerError> {
        let (index, adopt, bytes) = header(journal)?;
        if index < read_position(engine)? {
            return Err(FlowerError::Decode(
                "snapshot journal behind local position".into(),
            ));
        }
        let local = super::read_incarnation(engine)?;
        if local != 0 && adopt != 0 && local != adopt {
            return Err(FlowerError::HistoryChanged {
                local,
                remote: adopt,
            });
        }
        match self.finish_journal(engine, index, adopt, bytes, before_pull) {
            // A damaged body with a known index and lineage can be
            // replaced by a covering snapshot. Deltas still fail closed.
            Err(FlowerError::Decode(_)) if before_pull => Ok(()),
            result => result,
        }
    }

    fn finish_journal(
        &self,
        engine: &mut Engine,
        index: u64,
        adopt: u64,
        bytes: &[u8],
        before_pull: bool,
    ) -> Result<(), FlowerError> {
        let resumed = if let Some(names) = bytes.strip_prefix(RELOAD) {
            let dbs: Vec<Vec<u8>> = serde_json::from_slice(names).map_err(journal_error)?;
            self.publish(engine, None, index, adopt, &dbs)
        } else {
            self.install_image(engine, index, adopt, bytes, true)
        };
        match resumed {
            // A module unavailable on this device may disappear in a
            // newer snapshot. Ask from the old durable position, but
            // never let an entry batch bypass an unfinished reload.
            Err(ReloadError::Builder(_)) if before_pull => Ok(()),
            result => result.map_err(Into::into),
        }
    }

    fn finish_install(
        write: &WriteTxn,
        index: u64,
        adopt: u64,
        dbs: &[Vec<u8>],
    ) -> Result<(), FlowerError> {
        let followed = write
            .meta_u64(SYNC_DB, SYNC_INCARNATION)
            .map_err(engine_err)?;
        // A pre-incarnation image can also replace a group we already follow.
        let history = if followed == 0 { adopt } else { followed };
        if history != 0 {
            replication::establish(write, history).map_err(engine_err)?;
        }
        for db in dbs {
            if db != CLUSTER_DB {
                replication::register(write, db).map_err(engine_err)?;
            }
        }
        let mut adopt = (followed == 0 && adopt != 0).then_some(adopt);
        record_position(write, index, &mut adopt)?;
        write
            .set_meta(SYNC_DB, CHECKED_INDEXES, b"1")
            .map_err(engine_err)?;
        write
            .delete_meta(SYNC_DB, SYNC_INSTALL)
            .map_err(engine_err)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        WireBatch,
        testing::{MockBody, MockReply, MockTransport},
    };
    use flower_engine::intent::INTENT_DB;
    use flower_engine::{snapshot::encode_snapshot, storage::GroupStore};
    use std::{io::Write, sync::Arc};

    fn batch<W>(index: u64, bytes: Vec<u8>) -> flower_protocol::SyncBatch<W> {
        flower_protocol::SyncBatch {
            version: flower_protocol::SYNC_VERSION,
            since: 0,
            current: index,
            incarnation: 11,
            entries: vec![],
            snapshot: Some(flower_protocol::SyncSnapshot {
                last_index: index,
                bytes,
            }),
        }
    }

    fn delta() -> WireBatch {
        WireBatch {
            snapshot: None,
            ..batch(9, Vec::new())
        }
    }

    fn device(dir: &tempfile::TempDir) -> SyncClient {
        let store = GroupStore::create(dir.path().join("device.redb")).unwrap();
        SyncClient::test_device(store)
    }

    fn source(dir: &tempfile::TempDir) -> GroupStore {
        let store = GroupStore::create(dir.path().join("source.redb")).unwrap();
        let write = store.begin_write().unwrap();
        for db in [b"one", b"two"] {
            write.set_meta(db, b"data", b"new").unwrap();
        }
        write.commit().unwrap();
        store
    }

    fn image(store: &GroupStore, names: &[&[u8]], index: u64, bad_last: bool) -> Vec<u8> {
        let (views, mut payloads): (Vec<_>, Vec<_>) = names
            .iter()
            .map(|db| encode_snapshot(store, db).unwrap())
            .unzip();
        if bad_last {
            payloads.last_mut().unwrap().pop();
        }
        transport::image(index, &views, |out| {
            for (meta, data) in views.iter().zip(payloads) {
                let mut frames = transport::frames::Frames::new(&mut *out, &meta.db);
                frames.write_all(&data)?;
                frames.finish()?;
            }
            Ok(())
        })
        .unwrap()
    }

    fn replacement(store: &GroupStore, names: &[&[u8]], index: u64) -> Arc<MockTransport> {
        let mut bytes = transport::batch_prefix(&batch::<()>(index, Vec::new())).unwrap();
        bytes.extend(image(store, names, index, false));
        MockTransport::scripted([MockReply {
            body: MockBody::Full(bytes),
            ..MockReply::ok(serde_json::Value::Null)
        }])
    }

    #[tokio::test]
    async fn incompatible_sync_cannot_seed_a_fresh_replica() {
        let dir = tempfile::tempdir().unwrap();
        let source = source(&dir);
        let mut client = device(&dir);
        let snapshot = image(&source, &[b"one"], 9, false);
        // State machine 17 advertised versions 1 and 2 for both kinds
        // of sync response. A fresh replica cannot rely on history checks.
        for version in [
            1,
            2,
            18,
            26,
            27,
            0x5826,
            0x5827,
            0x5837,
            0x5926,
            0x5927,
            0x5937,
            flower_protocol::SYNC_VERSION + 1,
        ] {
            for with_snapshot in [false, true] {
                let mut header = batch::<()>(9, Vec::new());
                header.version = version;
                if !with_snapshot {
                    header.snapshot = None;
                }
                let mut body = transport::batch_prefix(&header).unwrap();
                if with_snapshot {
                    body.extend_from_slice(&snapshot);
                }
                client.transport = MockTransport::scripted([MockReply {
                    body: MockBody::Full(body),
                    ..MockReply::ok(serde_json::Value::Null)
                }]);
                assert!(matches!(
                    client.sync_once(32).await,
                    Err(FlowerError::Unsupported(_))
                ));
                assert_eq!(client.position().await.unwrap(), 0);
                assert_eq!(client.incarnation().await.unwrap(), 0);
                let read = client.engine.lock().await.store().begin_read().unwrap();
                assert_eq!(read.meta(b"one", b"data").unwrap(), None);
            }
        }
        client.transport = replacement(&source, &[b"one"], 9);
        assert!(client.sync_once(32).await.unwrap().snapshot);
        assert_eq!(client.incarnation().await.unwrap(), 11);
        assert_eq!(client.position().await.unwrap(), 9);
    }

    #[tokio::test]
    async fn only_matching_snapshots_and_deltas_can_seed_and_advance_a_replica() {
        let dir = tempfile::tempdir().unwrap();
        let source = source(&dir);
        let client = device(&dir);
        let snapshot = batch(7, image(&source, &[b"one"], 7, false));
        for version in [1, 2] {
            for mut incompatible in [delta(), batch(9, image(&source, &[b"one"], 9, false))] {
                incompatible.version = version;
                assert!(matches!(
                    client.apply_batch(&incompatible).await,
                    Err(FlowerError::Unsupported(_))
                ));
                assert_eq!(client.position().await.unwrap(), 0);
                assert_eq!(client.incarnation().await.unwrap(), 0);
            }
        }
        client.apply_batch(&snapshot).await.unwrap();
        let mut next = delta();
        next.since = 7;
        assert_eq!(next.version, flower_protocol::SYNC_VERSION);
        assert_eq!(client.apply_batch(&next).await.unwrap().current, 9);
        assert_eq!(client.position().await.unwrap(), 9);
        assert_eq!(client.incarnation().await.unwrap(), 11);
    }

    #[tokio::test]
    async fn a_group_snapshot_can_cover_a_missed_retirement() {
        use flower_engine::placement::{self, Placement, PlacementCommand::*, Stage};

        for (moved, returning) in [(false, false), (true, false), (true, true)] {
            let dir = tempfile::tempdir().unwrap();
            let source = source(&dir);
            let client = device(&dir);
            let db = b"one".as_slice();
            let names = &[db, CLUSTER_DB];
            let place = |index, command| {
                let write = source.begin_write().unwrap();
                let (outcome, _) = placement::apply(&write, db, &command, index).unwrap();
                outcome.unwrap();
                replication::register(&write, db).unwrap();
                write.commit().unwrap();
            };
            let write = source.begin_write().unwrap();
            replication::establish(&write, 11).unwrap();
            write.commit().unwrap();
            let epoch = 1;
            place(
                1,
                Create {
                    epoch,
                    op: "create".into(),
                },
            );
            // Even a later group index cannot excuse an active view going backwards.
            let mut rollback = batch(5, image(&source, names, 5, false));
            rollback.since = 2;
            let write = source.begin_write().unwrap();
            write.set_meta_u64(db, meta::APPLIED_LOG, 2).unwrap();
            write.commit().unwrap();
            let initial = batch(2, image(&source, names, 2, false));
            client.apply_batch(&initial).await.unwrap();
            assert!(client.apply_batch(&rollback).await.is_err());
            assert_eq!(client.position().await.unwrap(), 2);

            let op = String::from("remove");
            if moved {
                let to = String::from("other");
                place(
                    3,
                    Freeze {
                        epoch,
                        op: op.clone(),
                    },
                );
                place(4, Retire { epoch, op, to });
            } else {
                place(3, Discard { epoch, op });
            }
            if returning {
                place(
                    5,
                    ImportBegin {
                        epoch: 3,
                        op: "return".into(),
                        source: "other".into(),
                        stage: Stage::Base,
                        keep: false,
                    },
                );
            }
            // A group index no later than the last write cannot cover its removal.
            let mut stale = batch(2, image(&source, names, 2, false));
            stale.since = 2;
            assert!(client.apply_batch(&stale).await.is_err());
            // A standalone image lacks proof that the removal came later.
            let (meta, bytes) = encode_snapshot(&source, db).unwrap();
            assert_eq!(meta.applied_log, 0);
            {
                let engine = client.engine.lock().await;
                assert!(
                    flower_engine::snapshot::apply_snapshot(engine.store(), &meta, &bytes).is_err()
                );
                let read = engine.store().begin_read().unwrap();
                assert_eq!(read.meta_u64(db, meta::APPLIED_LOG).unwrap(), 2);
                assert!(read.meta(db, b"data").unwrap().is_some());
            }
            let mut next = batch(5, image(&source, names, 5, false));
            next.since = 2;
            client.apply_batch(&next).await.unwrap();
            assert_eq!(client.position().await.unwrap(), 5);
            let read = client.engine.lock().await.store().begin_read().unwrap();
            assert_eq!(read.meta(db, b"data").unwrap(), None);
            let placement = placement::read(&read, db).unwrap().unwrap();
            if returning {
                assert!(matches!(placement, Placement::Importing { epoch: 3, .. }));
            } else {
                assert!(matches!(placement, Placement::Retired { epoch: 1, .. }));
            }
        }
    }

    #[tokio::test]
    async fn incompatible_legacy_indexes_block_install_and_a_delta_at_the_boundary() {
        let dir = tempfile::tempdir().unwrap();
        let source = source(&dir);
        let write = source.begin_write().unwrap();
        replication::register(&write, b"one").unwrap();
        write
            .set_meta_u64(SYNC_DB, crate::sync::SYNC_POS, 7)
            .unwrap();
        write
            .set_meta(b"one", &crate::sync::code_identity_key("app"), &[7; 32])
            .unwrap();
        write
            .put_code(
                b"one",
                &[7; 32],
                b"wasm",
                br#"{
            "collections":[{"name":"cells","key":{"type":"string"},"value":{"type":"json"},
                "indexes":[{"name":"by_v","fields":["v"]}],"references":[]}],
            "definitions":[],"triggers":[]
        }"#,
            )
            .unwrap();
        let collection = write.intern(b"one", b"app\0cells").unwrap();
        let index = write.intern(b"one", b"app\0cells\0by_v").unwrap();
        let key = br#""row""#;
        write
            .put_record(b"one", collection, key, br#"{"v":1.0000000000000007}"#)
            .unwrap();
        write
            .put_index_entry(b"one", index, &[b"1.0000000000000009"], key)
            .unwrap();
        write.commit().unwrap();

        // Only a persisted install journal can still deliver a legacy image.
        let journal = image(&source, &[b"one"], 7, false);
        let fresh = device(&dir);
        let at_boundary = SyncClient::test_device(source);
        let mut next = delta();
        next.since = 7;
        let upgraded = GroupStore::create(dir.path().join("upgraded.redb")).unwrap();
        let replay = fresh.finish_journal(&mut *fresh.engine.lock().await, 7, 11, &journal, false);
        let advance = at_boundary.apply_batch(&next).await.map(drop);
        for (client, result, position) in [(&fresh, replay, 0), (&at_boundary, advance, 7)] {
            let err = result.unwrap_err();
            assert!(
                matches!(err, FlowerError::Decode(ref message) if message.contains("app.cells.by_v")),
                "{err}"
            );
            assert_eq!(client.position().await.unwrap(), position);
            let read = client.engine.lock().await.store().begin_read().unwrap();
            assert!(read.meta(SYNC_DB, CHECKED_INDEXES).unwrap().is_none());
            assert!(read.meta(SYNC_DB, SYNC_INSTALL).unwrap().is_none());
            assert_eq!(
                read.get_record(b"one", collection, key).unwrap().is_some(),
                position != 0
            );
            drop(read);
            // A covering current image can replace either rejected state.
            let mut replacement = batch(10, image(&upgraded, &[b"one"], 10, false));
            replacement.since = position;
            assert!(client.apply_batch(&replacement).await.unwrap().snapshot);
            assert_eq!(client.position().await.unwrap(), 10);
            let read = client.engine.lock().await.store().begin_read().unwrap();
            assert!(read.meta(SYNC_DB, CHECKED_INDEXES).unwrap().is_some());
            assert!(read.get_record(b"one", collection, key).unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn a_synced_session_receipt_outweighs_a_late_retry_refusal() {
        use crate::{IntentQueue, SubmitSummary, queue::receipt_identity};
        use flower_engine::{
            intent::IntentStatus,
            retention::request_fingerprint,
            retry::{Committed, FailureData, Outcome, Receipt},
        };
        use flower_sdk::{Value, fail};

        for (status, code, failed, prune) in [
            (401, "unauthorized", false, false),
            (403, "forbidden", true, false),
            (403, "forbidden", false, true),
            (422, "retry_session_forbidden", false, false),
            (422, "retry_session_forbidden", false, true),
            (422, "deadline_exceeded", true, false),
            (500, "outcome_unavailable", true, false),
            (503, "overloaded", false, false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let source = source(&dir);
            let client = device(&dir);
            let key = flower_protocol::session_request_id(11, 2, &[8; 16], 1);
            let id = key.as_bytes();
            let fingerprint = request_fingerprint("app", "put", &Value::Null, None).unwrap();
            {
                let mut engine = client.engine.lock().await;
                engine
                    .enqueue_intent(b"one", "app/put", &Value::Null, id, &fingerprint, None, 1)
                    .unwrap();
                engine.mark_intent(id, IntentStatus::Submitted).unwrap();
            }
            // The first reply was lost. Hold the retry open while the
            // device learns the original outcome from the replica.
            let (mut refusal, held) = MockReply::event_stream(
                &serde_json::json!({"ok":false, "code":code, "message":"retry refused"})
                    .to_string(),
            );
            refusal.status = status;
            let transport = MockTransport::scripted([refusal]);
            let queue = IntentQueue::new(transport.client(), client.engine.clone());
            let mut run = std::pin::pin!(queue.submit_pending(1));
            assert!(futures_util::poll!(&mut run).is_pending());

            let receipt = Receipt {
                entity_target: None,
                result: Some(if failed {
                    Outcome::Failure(FailureData {
                        code: "declined".into(),
                        message: "rejected".into(),
                        details: None,
                    })
                } else {
                    Outcome::Value(b"null".to_vec())
                }),
                fingerprint,
                floor: 2,
                expires_at: 0,
                committed: Some(Committed {
                    revision: 5,
                    position: 11,
                }),
            };
            let write = source.begin_write().unwrap();
            write.set_meta_u64(b"one", meta::REVISION, 5).unwrap();
            write.set_meta_u64(b"one", meta::APPLIED_LOG, 11).unwrap();
            write
                .put_receipt(
                    b"one",
                    &receipt_identity(id).unwrap(),
                    &receipt.encode().unwrap(),
                )
                .unwrap();
            write.commit().unwrap();
            client
                .apply_batch(&batch(11, image(&source, &[b"one"], 11, false)))
                .await
                .unwrap();
            if prune {
                assert_eq!(queue.prune_finished(0).await.unwrap(), 1);
            }
            drop(held);
            assert_eq!(
                run.await.unwrap(),
                SubmitSummary {
                    submitted: usize::from(!prune && !failed),
                    failed_business: usize::from(!prune && failed),
                    still_pending: 0,
                },
                "{code}, prune={prune}"
            );
            let row = client.engine.lock().await.get_intent(id).unwrap();
            if prune {
                assert!(row.is_none());
                continue;
            }
            assert_eq!(
                row.unwrap().status,
                if failed {
                    IntentStatus::Failed {
                        failure: fail("declined", "rejected"),
                    }
                } else {
                    IntentStatus::Committed { revision: 5 }
                }
            );
        }
    }

    #[tokio::test]
    async fn a_snapshot_can_cover_an_authorized_write_after_receipt_collection() {
        use crate::IntentQueue;
        use flower_engine::intent::IntentStatus;

        for (history, revision, applied, covered) in [
            (11, 6, 9, true),
            (12, 6, 9, false), // subsequent restore
            (11, 4, 9, false), // revision not yet reached
            (11, 6, 7, false), // log position not yet reached
        ] {
            for (snapshot_first, guarded) in
                [(false, false), (true, false), (false, true), (true, true)]
            {
                let dir = tempfile::tempdir().unwrap();
                let source = source(&dir);
                let write = source.begin_write().unwrap();
                write
                    .set_meta_u64(b"one", meta::REVISION, revision)
                    .unwrap();
                write
                    .set_meta_u64(b"one", meta::APPLIED_LOG, applied)
                    .unwrap();
                write.commit().unwrap();
                let mut snapshot = batch(10, image(&source, &[b"one"], 10, false));
                snapshot.incarnation = history;
                let client = device(&dir);
                let id = flower_protocol::request_id(11, 1, &[7; 32]);
                {
                    let mut engine = client.engine.lock().await;
                    let args = flower_sdk::Value::Null;
                    if guarded {
                        let version =
                            flower_protocol::EntityVersion(format!("e1.{}", "0".repeat(64)));
                        engine
                            .enqueue_command_intent(
                                b"one",
                                "app",
                                "put",
                                &args,
                                id.as_bytes(),
                                None,
                                Some(&version),
                                1,
                            )
                            .unwrap();
                    } else {
                        engine
                            .enqueue_intent(
                                b"one",
                                "app/put",
                                &args,
                                id.as_bytes(),
                                &[0; 32],
                                None,
                                1,
                            )
                            .unwrap();
                    }
                }
                let (response, held) = MockReply::event_stream(
                    r#"{"ok":true,"value":null,"revision":5,"position":8}"#,
                );
                let transport = MockTransport::scripted([response]);
                {
                    let queue = IntentQueue::new(transport.client(), client.engine.clone());
                    let mut run = std::pin::pin!(queue.submit_pending(1));
                    assert!(futures_util::poll!(&mut run).is_pending());
                    if snapshot_first {
                        client.apply_batch(&snapshot).await.unwrap();
                    }
                    drop(held);
                    assert_eq!(run.await.unwrap().submitted, 1);
                }
                // In the acknowledgement-first case the coordinates must
                // survive a restart until the next snapshot arrives.
                drop(client);
                let store = GroupStore::open(dir.path().join("device.redb")).unwrap();
                let client = SyncClient::test_device(store);
                if !snapshot_first {
                    client.apply_batch(&snapshot).await.unwrap();
                }
                let expected = if covered {
                    IntentStatus::Committed { revision: 5 }
                } else {
                    IntentStatus::Acknowledged
                };
                let intent = client
                    .engine
                    .lock()
                    .await
                    .get_intent(id.as_bytes())
                    .unwrap()
                    .unwrap();
                assert_eq!(intent.status, expected);
                let queue = IntentQueue::new(transport.client(), client.engine.clone());
                assert_eq!(queue.prune_finished(0).await.unwrap(), usize::from(covered));
            }
        }
    }

    #[tokio::test]
    async fn a_snapshot_cannot_publish_writes_beyond_its_covered_index() {
        let dir = tempfile::tempdir().unwrap();
        let source = source(&dir);
        let client = device(&dir);
        let write = source.begin_write().unwrap();
        write.set_meta_u64(b"two", meta::APPLIED_LOG, 10).unwrap();
        write.commit().unwrap();
        // Both views have valid payloads and checksums, but replaying the
        // next write at 10 would fail to advance the second database.
        let names: &[&[u8]] = &[b"one", b"two"];
        let early = batch(9, image(&source, names, 9, false));
        assert!(matches!(
            client.apply_batch(&early).await,
            Err(FlowerError::Decode(_))
        ));
        assert_eq!(client.position().await.unwrap(), 0);
        let read = client.engine.lock().await.store().begin_read().unwrap();
        assert!(read.meta(b"one", b"data").unwrap().is_none());
        assert!(read.meta(b"two", b"data").unwrap().is_none());
        let covered = batch(10, image(&source, names, 10, false));
        assert!(client.apply_batch(&covered).await.unwrap().snapshot);
    }

    #[tokio::test]
    async fn a_bad_final_view_or_checksum_aborts_every_view_and_the_journal() {
        let dir = tempfile::tempdir().unwrap();
        let source = source(&dir);
        let client = device(&dir);
        let write = client.engine.lock().await.store().begin_write().unwrap();
        write.set_meta(b"one", b"data", b"original").unwrap();
        write.set_meta(INTENT_DB, b"queue", b"pending").unwrap();
        write.commit().unwrap();
        let dbs: &[&[u8]] = &[b"one", b"two"];
        let mut bad_checksum = image(&source, dbs, 9, false);
        *bad_checksum.last_mut().unwrap() ^= 1;
        let mut extra = image(&source, dbs, 9, false);
        extra.push(0);
        for bytes in [
            image(&source, dbs, 9, true),
            bad_checksum,
            extra,
            image(&source, &[b"one", b"one"], 9, false),
            image(&source, &[b"one", SYNC_DB], 9, false),
            image(&source, &[b"one", INTENT_DB], 9, false),
        ] {
            assert!(client.apply_batch(&batch(9, bytes)).await.is_err());
            let read = client.engine.lock().await.store().begin_read().unwrap();
            assert_eq!(read.meta(b"one", b"data").unwrap().unwrap(), b"original");
            assert!(read.meta(b"two", b"data").unwrap().is_none());
            assert_eq!(read.meta(INTENT_DB, b"queue").unwrap().unwrap(), b"pending");
            assert!(read.meta(SYNC_DB, SYNC_INSTALL).unwrap().is_none());
            assert_eq!(client.position().await.unwrap(), 0);
            assert_eq!(client.incarnation().await.unwrap(), 0);
        }
    }

    #[tokio::test]
    async fn a_group_snapshot_removes_databases_missing_from_the_new_history() {
        let dir = tempfile::tempdir().unwrap();
        let source = source(&dir);
        let mut client = device(&dir);
        client.build_runtime = Arc::new(|_, _, _| {
            Ok(Box::new(flower_engine::runtime::ClosureRuntime::new(
                |_, _, _, _, _| unreachable!(),
            )))
        });
        // A device can follow an unlabelled group before adopting a
        // history. Only a snapshot may replace that whole state.
        let write = source.begin_write().unwrap();
        add_module(&write);
        replication::register(&write, b"one").unwrap();
        write.commit().unwrap();
        let mut initial = batch(7, image(&source, &[b"one", CLUSTER_DB], 7, false));
        initial.incarnation = 0;
        client.apply_batch(&initial).await.unwrap();
        assert!(client.engine.lock().await.is_deployed(b"one", "app"));
        let write = client.engine.lock().await.store().begin_write().unwrap();
        write.set_meta(INTENT_DB, b"queue", b"pending").unwrap();
        write.commit().unwrap();

        let write = source.begin_write().unwrap();
        write
            .delete_meta(CLUSTER_DB, &replication::registry_name(b"one"))
            .unwrap();
        replication::establish(&write, 11).unwrap();
        replication::register(&write, b"two").unwrap();
        write.commit().unwrap();
        let mut next = batch(9, image(&source, &[b"two", CLUSTER_DB], 9, false));
        next.since = 7;
        client.apply_batch(&next).await.unwrap();
        assert_eq!(client.incarnation().await.unwrap(), 11);
        let engine = client.engine.lock().await;
        let read = engine.store().begin_read().unwrap();
        assert_eq!(replication::registered(&read).unwrap(), [b"two"]);
        assert_eq!(read.meta(b"two", b"data").unwrap().unwrap(), b"new");
        assert_eq!(read.meta(INTENT_DB, b"queue").unwrap().unwrap(), b"pending");
        assert!(read.meta(b"one", b"data").unwrap().is_none());
        assert!(!engine.is_deployed(b"one", "app"));
    }

    #[tokio::test]
    async fn cluster_registry_and_history_must_match_the_image() {
        let dir = tempfile::tempdir().unwrap();
        let source = source(&dir);
        let client = device(&dir);
        let views: &[&[u8]] = &[b"one", CLUSTER_DB];
        for missing in [INTENT_DB, SYNC_DB, b"two".as_slice()] {
            let key = replication::registry_name(missing);
            let write = source.begin_write().unwrap();
            write.set_meta(CLUSTER_DB, &key, b"1").unwrap();
            write.commit().unwrap();
            let snapshot = batch(9, image(&source, views, 9, false));
            assert!(matches!(
                client.apply_batch(&snapshot).await,
                Err(FlowerError::Decode(_))
            ));
            let write = source.begin_write().unwrap();
            write.delete_meta(CLUSTER_DB, &key).unwrap();
            write.commit().unwrap();
        }
        let write = source.begin_write().unwrap();
        write
            .set_meta_u64(CLUSTER_DB, meta::HISTORY_INCARNATION, 12)
            .unwrap();
        replication::register(&write, b"one").unwrap();
        write.commit().unwrap();
        let mut snapshot = batch(9, image(&source, views, 9, false));
        for claimed in [11, 0] {
            snapshot.incarnation = claimed;
            assert!(matches!(
                client.apply_batch(&snapshot).await,
                Err(FlowerError::Decode(_))
            ));
        }
        // The group label now agrees, but its database still belongs
        // to history 12. Registration must never silently relabel it.
        let write = source.begin_write().unwrap();
        write
            .set_meta_u64(CLUSTER_DB, meta::HISTORY_INCARNATION, 11)
            .unwrap();
        write.commit().unwrap();
        for names in [views, &views[..1]] {
            let snapshot = batch(9, image(&source, names, 9, false));
            assert!(matches!(
                client.apply_batch(&snapshot).await,
                Err(FlowerError::Decode(_))
            ));
        }
        assert_eq!(client.position().await.unwrap(), 0);
        let read = client.engine.lock().await.store().begin_read().unwrap();
        assert!(read.meta(SYNC_DB, SYNC_INSTALL).unwrap().is_none());
        assert!(read.meta(b"one", b"data").unwrap().is_none());
        drop(read);

        // A pre-incarnation group snapshot can still adopt the batch history.
        let write = source.begin_write().unwrap();
        write
            .delete_meta(CLUSTER_DB, meta::HISTORY_INCARNATION)
            .unwrap();
        write
            .delete_meta(b"one", meta::HISTORY_INCARNATION)
            .unwrap();
        write.commit().unwrap();
        let snapshot = batch(9, image(&source, views, 9, false));
        client.apply_batch(&snapshot).await.unwrap();
        let mut next = batch(10, image(&source, views, 10, false));
        next.since = 9;
        client.apply_batch(&next).await.unwrap();
        let read = client.engine.lock().await.store().begin_read().unwrap();
        assert_eq!(
            read.meta_u64(CLUSTER_DB, meta::HISTORY_INCARNATION)
                .unwrap(),
            11
        );
        assert_eq!(client.incarnation().await.unwrap(), 11);
    }

    #[test]
    fn storage_failures_do_not_authorize_replacing_the_journal() {
        for error in [Error::storage("busy"), Error::Io("disk".into())] {
            assert!(matches!(image_error(error), FlowerError::Engine(_)));
        }
    }

    #[tokio::test]
    async fn malformed_code_cannot_leave_an_unrecoverable_marker() {
        let dir = tempfile::tempdir().unwrap();
        let source = source(&dir);
        let write = source.begin_write().unwrap();
        add_module(&write);
        write
            .set_meta(b"two", &crate::sync::code_identity_key("app"), &[7; 32])
            .unwrap();
        write.commit().unwrap();
        let mut client = device(&dir);
        client.build_runtime = Arc::new(|_, _, _| Err("unavailable".into()));
        let bytes = image(&source, &[b"one", b"two"], 9, false);
        assert!(matches!(
            client.apply_batch(&batch(9, bytes)).await,
            Err(FlowerError::Decode(_))
        ));
        let read = client.engine.lock().await.store().begin_read().unwrap();
        assert!(read.meta(SYNC_DB, SYNC_INSTALL).unwrap().is_none());
        assert!(read.meta(b"one", b"data").unwrap().is_none());
        assert_eq!(client.position().await.unwrap(), 0);
    }

    fn add_module(write: &flower_engine::storage::WriteTxn) {
        write
            .set_meta(b"one", &crate::sync::code_identity_key("app"), &[7; 32])
            .unwrap();
        write
            .put_code(
                b"one",
                &[7; 32],
                b"wasm",
                br#"{"collections":[],"definitions":[],"triggers":[]}"#,
            )
            .unwrap();
    }

    #[tokio::test]
    async fn failed_builder_can_read_the_catalog_and_fetch_a_replacement() {
        let dir = tempfile::tempdir().unwrap();
        let source = source(&dir);
        let mut client = device(&dir);
        let reader = client.engine.lock().await.reader();
        client.build_runtime = Arc::new(move |_, _, _| {
            let _version = reader.code_version(b"one");
            Err("unavailable".into())
        });

        let write = source.begin_write().unwrap();
        add_module(&write);
        write.commit().unwrap();
        let bytes = image(&source, &[b"one"], 9, false);
        assert!(matches!(
            client.apply_batch(&batch(9, bytes)).await,
            Err(FlowerError::Engine(_))
        ));
        // The pending rows are durable. An incremental reply cannot
        // advance over the failure, even if it includes only blanks.
        assert!(matches!(
            client.apply_batch(&delta()).await,
            Err(FlowerError::Engine(_))
        ));
        assert_eq!(client.position().await.unwrap(), 0);

        let write = source.begin_write().unwrap();
        write
            .delete_meta(b"one", &crate::sync::code_identity_key("app"))
            .unwrap();
        write.commit().unwrap();
        let mock = replacement(&source, &[b"one"], 12);
        client.transport = mock.clone();
        let p = client.sync_once(32).await.unwrap();
        assert_eq!(mock.requests()[0].path, "/v1/sync?since=0&limit=32");
        assert!(p.snapshot);
        assert_eq!(client.position().await.unwrap(), 12);
        assert_eq!(client.incarnation().await.unwrap(), 11);
    }

    fn submit_standalone(engine: &mut Engine, id: &[u8]) {
        use flower_engine::intent::IntentStatus;

        engine
            .enqueue_intent(
                b"two",
                "app/put",
                &flower_sdk::Value::Null,
                id,
                &[0; 32],
                None,
                1,
            )
            .unwrap();
        engine.mark_intent(id, IntentStatus::Submitted).unwrap();
    }

    fn put_standalone_receipt(write: &WriteTxn, key: &[u8]) {
        use flower_engine::retry::{Committed, Outcome, Receipt};

        let receipt = Receipt {
            entity_target: None,
            result: Some(Outcome::Value(b"null".to_vec())),
            fingerprint: [42; 32],
            floor: 1,
            expires_at: 0,
            committed: Some(Committed {
                revision: 5,
                position: 8,
            }),
        };
        write.set_meta_u64(b"two", meta::REVISION, 5).unwrap();
        write.set_meta_u64(b"two", meta::APPLIED_LOG, 8).unwrap();
        write
            .put_receipt(b"two", key, &receipt.encode().unwrap())
            .unwrap();
    }

    #[tokio::test]
    async fn a_replacement_reconciles_legacy_receipts_before_collection() {
        use flower_engine::intent::IntentStatus;

        let dir = tempfile::tempdir().unwrap();
        let source = source(&dir);
        let client = device(&dir);
        let id = flower_protocol::request_id(11, 1, &[7; 32]);
        let id = id.as_bytes();
        let key = crate::queue::receipt_identity(id).unwrap();
        let write = source.begin_write().unwrap();
        put_standalone_receipt(&write, &key);
        write.commit().unwrap();
        let views: &[&[u8]] = &[b"two"];
        client
            .apply_batch(&batch(9, image(&source, views, 9, false)))
            .await
            .unwrap();

        // An older device can have both the receipt and an acknowledged
        // intent without the coordinates introduced for snapshot coverage.
        {
            let mut engine = client.engine.lock().await;
            submit_standalone(&mut engine, id);
            engine.mark_intent(id, IntentStatus::Acknowledged).unwrap();
        }
        drop(client);

        let write = source.begin_write().unwrap();
        write.delete_receipt(b"two", &key).unwrap();
        write.commit().unwrap();
        let client =
            SyncClient::test_device(GroupStore::open(dir.path().join("device.redb")).unwrap());
        let mut next = batch(12, image(&source, views, 12, false));
        next.since = 9;
        client.apply_batch(&next).await.unwrap();
        let engine = client.engine.lock().await;
        assert_eq!(
            engine.get_intent(id).unwrap().unwrap().status,
            IntentStatus::Committed { revision: 5 }
        );
    }

    #[tokio::test]
    async fn a_replacement_keeps_receipt_arrivals_from_a_failed_reload() {
        let dir = tempfile::tempdir().unwrap();
        let source = source(&dir);
        let mut client = device(&dir);
        client.build_runtime = Arc::new(|_, _, _| Err("unavailable".into()));
        // The standalone POST lost its reply. Only sync has seen the receipt.
        let id = flower_protocol::request_id(11, 1, &[7; 32]);
        let id = id.as_bytes();
        let key = crate::queue::receipt_identity(id).unwrap();
        {
            let mut engine = client.engine.lock().await;
            submit_standalone(&mut engine, id);
        }
        let write = source.begin_write().unwrap();
        add_module(&write);
        put_standalone_receipt(&write, &key);
        write.commit().unwrap();
        let views: &[&[u8]] = &[b"one", b"two"];
        let snapshot = batch(9, image(&source, views, 9, false));
        assert!(matches!(
            client.apply_batch(&snapshot).await,
            Err(FlowerError::Engine(_))
        ));

        // The next image removes the unavailable module and collects the
        // receipt. The device must still suppress the mutation's preview.
        let write = source.begin_write().unwrap();
        write
            .delete_meta(b"one", &crate::sync::code_identity_key("app"))
            .unwrap();
        write.delete_receipt(b"two", &key).unwrap();
        write.commit().unwrap();
        client.transport = replacement(&source, views, 12);
        assert!(client.sync_once(32).await.unwrap().snapshot);
        let engine = client.engine.lock().await;
        let read = engine.store().begin_read().unwrap();
        assert!(read.get_receipt(b"two", &key).unwrap().is_none());
        let intent = engine.get_intent(id).unwrap().unwrap();
        assert!(intent.awaiting_authorization(&read).unwrap());
    }

    #[tokio::test]
    async fn failed_move_activation_cannot_commit_the_position() {
        use flower_engine::{
            batch::{BatchItem, Head},
            placement::{self, Placement, PlacementCommand},
            storage::meta,
        };
        let dir = tempfile::tempdir().unwrap();
        let mut client = device(&dir);
        let write = client.engine.lock().await.store().begin_write().unwrap();
        let staged = Placement::Staged {
            epoch: 2,
            op: "move".into(),
            source: "west".into(),
            revision: 0,
            digest: "0".repeat(32),
        };
        write
            .set_meta(
                b"one",
                meta::PLACEMENT,
                &serde_json::to_vec(&staged).unwrap(),
            )
            .unwrap();
        add_module(&write);
        write.commit().unwrap();
        client.build_runtime = Arc::new(|_, _, _| Err("unavailable".into()));
        let mut delta = delta();
        delta.entries.push(flower_protocol::SyncEntry {
            index: 9,
            write: crate::sync::WireWrite::Batch {
                items: vec![BatchItem::Placement {
                    db: b"one".to_vec(),
                    command: PlacementCommand::Activate {
                        epoch: 2,
                        op: "move".into(),
                    },
                }],
                writer: 1,
                seq: 1,
                follows: Head::Entry(0),
                proposed_ms: 5,
            },
        });
        let result = client.apply_batch(&delta).await;
        assert!(
            matches!(result,Err(FlowerError::Engine(ref e)) if e=="unavailable"),
            "{result:?}"
        );
        assert_eq!(client.position().await.unwrap(), 0);
        let read = client.engine.lock().await.store().begin_read().unwrap();
        assert_eq!(placement::read(&read, b"one").unwrap(), Some(staged));
        assert_eq!(Head::read(&read).unwrap(), Head::Entry(0));
    }

    #[tokio::test]
    async fn a_binary_journal_with_an_unavailable_module_can_pull_a_replacement_immediately() {
        let dir = tempfile::tempdir().unwrap();
        let source = source(&dir);
        let mut client = device(&dir);
        let write = source.begin_write().unwrap();
        add_module(&write);
        write.commit().unwrap();
        let mut journal = 9u64.to_be_bytes().to_vec();
        journal.extend_from_slice(&11u64.to_be_bytes());
        journal.extend(image(&source, &[b"one"], 9, false));
        let write = client.engine.lock().await.store().begin_write().unwrap();
        write.set_meta(SYNC_DB, SYNC_INSTALL, &journal).unwrap();
        write.commit().unwrap();

        // The module in the pre-upgrade journal has since been removed.
        // One pull should suffice even if it can no longer be loaded.
        let write = source.begin_write().unwrap();
        write
            .delete_meta(b"one", &crate::sync::code_identity_key("app"))
            .unwrap();
        write.commit().unwrap();
        client.build_runtime = Arc::new(|_, _, _| Err("unavailable".into()));
        client.transport = replacement(&source, &[b"one"], 12);
        assert!(client.sync_once(32).await.unwrap().snapshot);
        assert_eq!(client.position().await.unwrap(), 12);
        let read = client.engine.lock().await.store().begin_read().unwrap();
        assert!(read.meta(SYNC_DB, SYNC_INSTALL).unwrap().is_none());
    }

    async fn write_pending_image(client: &SyncClient, source: &GroupStore) -> Vec<u8> {
        let mut journal = 9u64.to_be_bytes().to_vec();
        journal.extend_from_slice(&11u64.to_be_bytes());
        journal.extend(image(source, &[b"one"], 9, false));
        let write = client.engine.lock().await.store().begin_write().unwrap();
        write.set_meta(SYNC_DB, SYNC_INSTALL, &journal).unwrap();
        write.commit().unwrap();
        journal
    }

    #[tokio::test]
    async fn a_foreign_or_invalid_batch_cannot_finish_a_pending_install() {
        let dir = tempfile::tempdir().unwrap();
        let source = source(&dir);
        let client = device(&dir);
        let journal = write_pending_image(&client, &source).await;

        for mut incoming in [delta(), batch(12, image(&source, &[b"one"], 12, false))] {
            incoming.incarnation = 22;
            assert!(matches!(
                client.apply_batch(&incoming).await,
                Err(FlowerError::HistoryChanged {
                    local: 11,
                    remote: 22
                })
            ));
            incoming.incarnation = 0;
            assert_eq!(client.apply_batch(&incoming).await.unwrap().current, 0);
            assert_eq!(client.position().await.unwrap(), 0);
            assert_eq!(client.incarnation().await.unwrap(), 0);
            let read = client.engine.lock().await.store().begin_read().unwrap();
            assert!(read.meta(b"one", b"data").unwrap().is_none());
            assert_eq!(
                read.meta(SYNC_DB, SYNC_INSTALL).unwrap().as_ref(),
                Some(&journal)
            );
        }
        let mut wrong_start = delta();
        wrong_start.since = 5;
        assert!(matches!(
            client.apply_batch(&wrong_start).await,
            Err(FlowerError::Decode(_))
        ));
        assert_eq!(client.position().await.unwrap(), 0);
        assert_eq!(client.apply_batch(&delta()).await.unwrap().current, 9);
    }

    #[tokio::test]
    async fn a_direct_delta_applies_only_the_suffix_after_recovery() {
        for since in [0, 9] {
            let dir = tempfile::tempdir().unwrap();
            let source = source(&dir);
            let client = device(&dir);
            write_pending_image(&client, &source).await;

            let mut incoming = delta();
            incoming.since = since;
            incoming.current = 12;
            for index in [9, 11].into_iter().filter(|index| *index > since) {
                incoming.entries.push(flower_protocol::SyncEntry {
                    index,
                    write: crate::sync::WireWrite::Keys {
                        db: b"one".to_vec(),
                        proposed_ms: index,
                    },
                });
            }
            let progress = client.apply_batch(&incoming).await.unwrap();
            assert_eq!(progress.applied, 1);
            assert_eq!(progress.current, 12);
            assert_eq!(client.position().await.unwrap(), 12);
            let read = client.engine.lock().await.store().begin_read().unwrap();
            assert_eq!(
                flower_engine::batch::Head::read(&read).unwrap(),
                flower_engine::batch::Head::Entry(11)
            );
        }
    }

    #[tokio::test]
    async fn binary_journals_resume_or_require_a_covering_snapshot() {
        for corrupt in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let source = source(&dir);
            let mut client = device(&dir);
            let mut journal = 9u64.to_be_bytes().to_vec();
            journal.extend_from_slice(&11u64.to_be_bytes());
            journal.extend(image(&source, &[b"one", b"two"], 9, false));
            if corrupt {
                journal.pop();
            }
            let write = client.engine.lock().await.store().begin_write().unwrap();
            write.set_meta(SYNC_DB, SYNC_INSTALL, &journal).unwrap();
            write.commit().unwrap();
            let progress = client.apply_batch(&delta()).await;
            if corrupt {
                assert!(matches!(progress, Err(FlowerError::Decode(_))));
                assert_eq!(client.position().await.unwrap(), 0);
                let read = client.engine.lock().await.store().begin_read().unwrap();
                assert!(read.meta(b"one", b"data").unwrap().is_none());
                assert_eq!(read.meta(SYNC_DB, SYNC_INSTALL).unwrap(), Some(journal));
                drop(read);
                client.transport = replacement(&source, &[b"one", b"two"], 9);
                assert!(client.sync_once(32).await.unwrap().snapshot);
            } else {
                assert_eq!(progress.unwrap().current, 9);
            }
            assert_eq!(client.position().await.unwrap(), 9);
            assert_eq!(client.incarnation().await.unwrap(), 11);
            let read = client.engine.lock().await.store().begin_read().unwrap();
            assert!(read.meta(SYNC_DB, SYNC_INSTALL).unwrap().is_none());
            assert_eq!(read.meta(b"one", b"data").unwrap().unwrap(), b"new");
            assert_eq!(read.meta(b"two", b"data").unwrap().unwrap(), b"new");
        }
    }
}
