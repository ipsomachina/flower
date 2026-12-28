use super::*;
use crate::{WireBatch, sync::CLUSTER_DB};
use flower_engine::{
    GroupStore,
    intent::IntentStatus,
    patch::{Patch, encode_multi_patch, encode_patch},
    replication::GROUP_EXPIRY_CLOCK,
    retention::RetentionCommand,
    retry::{Outcome, Receipt},
    storage::meta,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::SeqCst},
};

const DB: &[u8] = b"db";

fn patch(revision: u64) -> Patch {
    Patch {
        entity: Default::default(),
        db: DB.to_vec(),
        failed: false,
        versions: vec![],
        records: vec![],
        indexes: vec![],
        derived: vec![],
        drops: vec![],
        receipts: vec![],
        result: b"null".to_vec(),
        expected_revision: Some(revision),
        base_revision: revision,
    }
}

fn batch(since: u64, count: u64) -> WireBatch {
    WireBatch {
        version: flower_protocol::SYNC_VERSION,
        since,
        current: since + count,
        incarnation: 11,
        snapshot: None,
        entries: (since + 1..=since + count)
            .map(|index| WireEntry {
                index,
                write: WireWrite::Patch {
                    db: DB.to_vec(),
                    patch: encode_patch(&patch(index - 1)).unwrap(),
                    proposed_ms: index,
                },
            })
            .collect(),
    }
}

async fn check(client: &SyncClient, position: u64, revision: u64, head: Head, clock: u64) {
    assert_eq!(client.position().await.unwrap(), position);
    assert_eq!(client.incarnation().await.unwrap(), 11);
    let read = client.engine.lock().await.store().begin_read().unwrap();
    assert_eq!(read.meta_u64(DB, meta::REVISION).unwrap(), revision);
    assert_eq!(
        read.meta_u64(CLUSTER_DB, GROUP_EXPIRY_CLOCK).unwrap(),
        clock
    );
    assert_eq!(Head::read(&read).unwrap(), head);
}

#[tokio::test]
async fn groups_bound_durable_writes_and_never_retry_a_failed_commit() {
    for (fail_second, oversized) in [(false, false), (true, false), (true, true)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("device.redb");
        let store = GroupStore::create(&path).unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        store.set_before_durable(Arc::new(move || {
            if counter.fetch_add(1, SeqCst) == 1 && fail_second {
                return Err(flower_engine::error::Error::Io(
                    "injected sync failure".into(),
                ));
            }
            Ok(())
        }));
        let client = SyncClient::test_device(store);
        let count = 2 * MAX_ENTRIES as u64 + 2;
        let mut delta = batch(0, count);
        delta.current = count + 3;
        if oversized {
            // The byte threshold flushes the first two entries together,
            // even though the count limit has not been reached.
            let mut large = patch(1);
            large.result = format!(r#""{}""#, "x".repeat(FLUSH_BYTES)).into_bytes();
            delta.entries[1].write = WireWrite::Patch {
                db: DB.to_vec(),
                patch: encode_patch(&large).unwrap(),
                proposed_ms: 2,
            };
        }
        let view = client.engine.lock().await.reader().view().unwrap();
        assert!(view.anchor(DB).unwrap().is_some());
        let result = client.apply_batch(&delta).await;
        assert_eq!(result.is_err(), fail_second);
        if fail_second {
            // Failed writes must not certify future reads at reused revisions.
            assert!(view.anchor(DB).unwrap().is_none());
        }
        drop(view);
        assert_eq!(calls.load(SeqCst), if fail_second { 2 } else { 3 });
        drop(client);
        let reopened = SyncClient::test_device(GroupStore::open(&path).unwrap());
        if fail_second {
            let kept = if oversized { 2 } else { MAX_ENTRIES as u64 };
            check(&reopened, kept, kept, Head::Entry(kept), kept).await;
            delta.since = kept;
            delta.entries.drain(..kept as usize);
            assert_eq!(
                reopened.apply_batch(&delta).await.unwrap().applied,
                delta.entries.len()
            );
        }
        check(&reopened, count + 3, count, Head::Entry(count), count).await;
    }
}

#[tokio::test]
async fn only_the_first_established_incarnation_must_match_the_batch() {
    let dir = tempfile::tempdir().unwrap();
    let client =
        SyncClient::test_device(GroupStore::create(dir.path().join("device.redb")).unwrap());
    let proposal = |incarnation| WireWrite::Incarnation {
        incarnation,
        proposed_ms: 10,
    };
    // Both a fresh replica and one which synced before the group
    // established its history must reject contradictory labels.
    for since in [0, 1] {
        let mut delta = batch(since, 1);
        delta.entries[0].write = proposal(12);
        assert!(matches!(
            client.apply_batch(&delta).await,
            Err(FlowerError::Decode(_))
        ));
        assert_eq!(client.position().await.unwrap(), since);
        assert_eq!(client.incarnation().await.unwrap(), 0);
        let read = client.engine.lock().await.store().begin_read().unwrap();
        assert_eq!(
            read.meta_u64(CLUSTER_DB, meta::HISTORY_INCARNATION)
                .unwrap(),
            0
        );
        if since == 0 {
            delta.entries.clear();
            delta.incarnation = 0;
            client.apply_batch(&delta).await.unwrap();
        }
    }

    // A competing proposal can follow the winner in a valid log.
    let mut delta = batch(1, 2);
    delta.entries[0].write = proposal(11);
    delta.entries[1].write = proposal(12);
    client.apply_batch(&delta).await.unwrap();
    check(&client, 3, 0, Head::Entry(3), 10).await;
}

#[tokio::test]
async fn only_an_applied_removal_registers_the_database_across_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("device.redb");
    let client = SyncClient::test_device(GroupStore::create(&path).unwrap());
    let mut delta = batch(0, 3);
    delta.entries[0].write = WireWrite::Incarnation {
        incarnation: 11,
        proposed_ms: 1,
    };
    // Removing a missing module is refused, but a purge can be the
    // first accepted change in a database.
    for (entry, db, purge) in [(1, b"absent".as_slice(), false), (2, DB, true)] {
        delta.entries[entry].write = WireWrite::Remove {
            db: db.to_vec(),
            module: "app".into(),
            purge,
            proposed_ms: 2,
        };
    }
    let check_registration = |engine: &mut Engine| {
        let read = engine.store().begin_read().unwrap();
        assert_eq!(replication::registered(&read).unwrap(), [DB]);
        assert_eq!(read.meta_u64(DB, meta::HISTORY_INCARNATION).unwrap(), 11);
        assert_eq!(engine.purge_local(DB, 1).unwrap_err().code, "replicated_db");
    };
    client.apply_batch(&delta).await.unwrap();
    check_registration(&mut *client.engine.lock().await);
    drop(client);

    let reopened = SyncClient::test_device(GroupStore::open(&path).unwrap());
    reopened.apply_batch(&batch(3, 0)).await.unwrap();
    check_registration(&mut *reopened.engine.lock().await);
}

#[tokio::test]
async fn malformed_patch_rolls_back_its_own_writes_and_keeps_only_the_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let client =
        SyncClient::test_device(GroupStore::create(dir.path().join("device.redb")).unwrap());
    let mut delta = batch(0, 6);
    // The result is decoded after staging the new revision and clock.
    let mut invalid = patch(3);
    invalid.result = b"{".to_vec();
    delta.entries[3].write = WireWrite::Patch {
        db: DB.to_vec(),
        patch: encode_patch(&invalid).unwrap(),
        proposed_ms: 99,
    };
    assert!(client.apply_batch(&delta).await.is_err());
    check(&client, 3, 3, Head::Entry(3), 3).await;
    client.apply_batch(&batch(3, 3)).await.unwrap();
    check(&client, 6, 6, Head::Entry(6), 6).await;
}

#[tokio::test]
async fn staged_patches_see_each_others_revisions_head_and_monotone_clock() {
    let dir = tempfile::tempdir().unwrap();
    let client =
        SyncClient::test_device(GroupStore::create(dir.path().join("device.redb")).unwrap());
    let mut delta = batch(0, 5);
    delta.entries[1].write = WireWrite::MultiPatch {
        patches: encode_multi_patch(&[patch(1)]).unwrap(),
        proposed_ms: 8,
    };
    for (i, follows) in [
        (2, Head::Entry(2)),
        (3, Head::Batch { writer: 1, seq: 2 }),
        (4, Head::Entry(1)),
    ] {
        delta.entries[i].write = WireWrite::Batch {
            items: vec![BatchItem::Patch {
                db: DB.to_vec(),
                patch: encode_patch(&patch(i as u64)).unwrap(),
            }],
            follows,
            writer: 1,
            seq: i as u64,
            proposed_ms: 5,
        };
    }
    assert_eq!(client.apply_batch(&delta).await.unwrap().applied, 5);
    // Stale final batch advances the head, not the database revision.
    check(&client, 5, 4, Head::Entry(5), 8).await;
}

#[tokio::test]
async fn synced_receipt_settles_before_collection_in_the_same_raft_entry() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("device.redb");
    let client = SyncClient::test_device(GroupStore::create(&path).unwrap());
    let id = b"local";
    let receipt_id = crate::queue::receipt_identity(id).unwrap();
    {
        let mut engine = client.engine.lock().await;
        engine
            .enqueue_intent(
                DB,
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
    let mut p = patch(0);
    let receipt = Receipt {
        entity_target: None,
        result: Some(Outcome::Value(b"null".to_vec())),
        fingerprint: [0; 32],
        floor: 0,
        expires_at: 0,
        committed: None,
    };
    p.receipts
        .push((receipt_id.clone(), receipt.encode().unwrap()));
    let retention = |command| BatchItem::Retention {
        db: DB.to_vec(),
        command,
    };
    let mut delta = batch(0, 1);
    delta.entries[0].write = WireWrite::Batch {
        items: vec![
            retention(RetentionCommand::Rotate {
                epoch_ms: None,
                keep_epochs: 2,
            }),
            BatchItem::Patch {
                db: DB.to_vec(),
                patch: encode_patch(&p).unwrap(),
            },
            retention(RetentionCommand::Advance {
                from_epoch: 0,
                current_epoch: 2,
                min_epoch: 1,
            }),
            retention(RetentionCommand::Collect { limit: 10 }),
        ],
        follows: Head::Entry(0),
        writer: 1,
        seq: 1,
        proposed_ms: 1,
    };
    client.apply_batch(&delta).await.unwrap();
    drop(client);
    let engine = Engine::new(GroupStore::open(&path).unwrap());
    let read = engine.store().begin_read().unwrap();
    assert!(read.get_receipt(DB, &receipt_id).unwrap().is_none());
    assert_eq!(
        engine.get_intent(id).unwrap().unwrap().status,
        IntentStatus::Committed { revision: 1 }
    );
}

fn moved_database(source: &GroupStore, legacy: &[u8]) -> WireBatch {
    use flower_engine::{
        movement,
        placement::{PlacementCommand, Stage},
        retry::Committed,
    };

    // The source's lineage travels with the rows, but its log position does not.
    let write = source.begin_write().unwrap();
    write
        .set_meta(DB, meta::HISTORY_LINEAGE, &9u64.to_be_bytes())
        .unwrap();
    write.set_meta_u64(DB, meta::REVISION, 3).unwrap();
    let receipt = Receipt {
        entity_target: None,
        result: Some(Outcome::Value(b"null".to_vec())),
        fingerprint: [0; 32],
        floor: 1,
        expires_at: 0,
        committed: Some(Committed {
            revision: 2,
            position: 12,
        }),
    };
    let key = crate::queue::receipt_identity(legacy).unwrap();
    write
        .put_receipt(DB, &key, &receipt.encode().unwrap())
        .unwrap();
    write.commit().unwrap();
    let read = source.begin_read().unwrap();
    let page = movement::export_page(&read, DB, None, usize::MAX).unwrap();
    let rows = flower_engine::hex::encode(&movement::encode_changes(&page.changes));
    let digest = movement::digest(&read, DB).unwrap().hex();
    let mut delta = batch(0, 5);
    delta.entries[0].write = WireWrite::Incarnation {
        incarnation: 11,
        proposed_ms: 1,
    };
    let commands = [
        PlacementCommand::ImportBegin {
            epoch: 2,
            op: "m".into(),
            source: "east".into(),
            stage: Stage::Rest,
            keep: false,
        },
        PlacementCommand::ImportRows {
            epoch: 2,
            op: "m".into(),
            page: 0,
            rows,
        },
        PlacementCommand::ImportSeal {
            epoch: 2,
            op: "m".into(),
            revision: 3,
            digest,
        },
        PlacementCommand::Activate {
            epoch: 2,
            op: "m".into(),
        },
    ];
    let mut follows = Head::Entry(1);
    for (entry, command) in delta.entries[1..].iter_mut().zip(commands) {
        let seq = entry.index;
        entry.write = WireWrite::Batch {
            items: vec![BatchItem::Placement {
                db: DB.to_vec(),
                command,
            }],
            follows,
            writer: 1,
            seq,
            proposed_ms: seq,
        };
        follows = Head::Batch { writer: 1, seq };
    }
    delta
}

#[tokio::test]
async fn activation_settles_imported_receipts_and_writes_covered_by_the_move() {
    use flower_engine::intent::IntentAcknowledgement;
    for (split, guarded) in [(false, false), (true, false), (true, true)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("device.redb");
        let client = SyncClient::test_device(GroupStore::create(&path).unwrap());
        let legacy = flower_protocol::request_id(9, 1, &[7; 32]);
        let collected = flower_protocol::request_id(9, 1, &[8; 32]);
        let source = GroupStore::create(dir.path().join("source.redb")).unwrap();
        let mut delta = moved_database(&source, legacy.as_bytes());
        if split {
            let mut first = batch(0, 3);
            first.entries = delta.entries.drain(..3).collect();
            delta.since = 3;
            client.apply_batch(&first).await.unwrap();
        }
        {
            let mut engine = client.engine.lock().await;
            for id in [&legacy, &collected] {
                if guarded {
                    let version = flower_protocol::EntityVersion(format!("e1.{}", "0".repeat(64)));
                    engine
                        .enqueue_command_intent(
                            DB,
                            "app",
                            "put",
                            &flower_sdk::Value::Null,
                            id.as_bytes(),
                            None,
                            Some(&version),
                            2,
                        )
                        .unwrap();
                } else {
                    engine
                        .enqueue_intent(
                            DB,
                            "app/put",
                            &flower_sdk::Value::Null,
                            id.as_bytes(),
                            &[0; 32],
                            None,
                            2,
                        )
                        .unwrap();
                }
                engine
                    .mark_intent(id.as_bytes(), IntentStatus::Submitted)
                    .unwrap();
            }
            engine
                .mark_intent(legacy.as_bytes(), IntentStatus::Acknowledged)
                .unwrap();
            let ack = if split {
                // A replay at the destination can arrive while rows are still importing.
                IntentAcknowledgement {
                    incarnation: 11,
                    revision: 1,
                    position: 0,
                }
            } else {
                IntentAcknowledgement {
                    incarnation: 9,
                    revision: 1,
                    position: 11,
                }
            };
            engine
                .acknowledge_intent(collected.as_bytes(), ack)
                .unwrap();
        }
        if split {
            // Neither receipt nor revision is conclusive before activation.
            client.apply_batch(&batch(3, 0)).await.unwrap();
            let intents = client.engine.lock().await.list_intents(None).unwrap();
            assert!(
                intents
                    .iter()
                    .all(|i| i.status == IntentStatus::Acknowledged)
            );
        }
        client.apply_batch(&delta).await.unwrap();
        drop(client);
        let engine = Engine::new(GroupStore::open(&path).unwrap());
        let intents = engine.list_intents(None).unwrap();
        // Importing an ordinary receipt cannot settle a guarded edit. A
        // separately authorized write covered by the move can still settle.
        if guarded {
            assert_eq!(intents[0].status, IntentStatus::Acknowledged);
        } else {
            assert_eq!(intents[0].status, IntentStatus::Committed { revision: 2 });
        }
        assert_eq!(intents[1].status, IntentStatus::Committed { revision: 1 });
    }
}

#[tokio::test]
async fn incremental_writes_cannot_replace_device_metadata_or_intents() {
    let dir = tempfile::tempdir().unwrap();
    let client =
        SyncClient::test_device(GroupStore::create(dir.path().join("device.redb")).unwrap());
    for db in [crate::sync::SYNC_DB, flower_engine::intent::INTENT_DB] {
        let mut p = patch(0);
        p.db = db.to_vec();
        let patches = encode_multi_patch(&[p.clone()]).unwrap();
        for write in [
            WireWrite::Patch {
                db: db.to_vec(),
                patch: encode_patch(&p).unwrap(),
                proposed_ms: 5,
            },
            WireWrite::MultiPatch {
                patches: patches.clone(),
                proposed_ms: 5,
            },
            WireWrite::Batch {
                items: vec![BatchItem::MultiPatch { patches }],
                follows: Head::Entry(0),
                writer: 1,
                seq: 1,
                proposed_ms: 5,
            },
        ] {
            let mut delta = batch(0, 1);
            delta.entries[0].write = write;
            assert!(matches!(
                client.apply_batch(&delta).await,
                Err(FlowerError::Decode(_))
            ));
            assert_eq!(client.position().await.unwrap(), 0);
            let read = client.engine.lock().await.store().begin_read().unwrap();
            assert_eq!(read.meta_u64(db, meta::REVISION).unwrap(), 0);
            assert_eq!(read.meta_u64(CLUSTER_DB, GROUP_EXPIRY_CLOCK).unwrap(), 0);
        }
    }
}
