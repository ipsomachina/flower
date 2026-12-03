use super::super::GroupLayout;
use super::*;
use flower_cluster::group::GroupId;
use flower_engine::catalog::CatalogChange;
use flower_engine::movement;
use flower_engine::patch::{Patch, RecordWrite, encode_multi_patch};
use flower_engine::placement::Stage;
use flower_engine::txn::{Participant, PlacedDb, PreparedRecord};
use std::fs;

fn change(group: &Group, cmd: CatalogChange) {
    let tx = group.engine.store().begin_write().unwrap();
    catalog::apply(&tx, &cmd, 100).unwrap().unwrap();
    tx.commit().unwrap();
}

fn fixture(dir: &Path) -> (Replacement, Group, Group) {
    let plan = Replacement {
        operation: "1".repeat(32),
        plan_digest: "a".repeat(64),
        peers: [(1, "127.0.0.1:8001".into())].into(),
        groups: vec![
            GroupLayout {
                group: GroupId::root(),
                voters: [1].into(),
            },
            GroupLayout {
                group: GroupId::new("east", 42).unwrap(),
                voters: [1].into(),
            },
        ],
    };
    let data = dir.join("groups/east");
    fs::create_dir_all(&data).unwrap();
    for path in [dir, &data] {
        GroupStore::create(path.join(GROUP_FILE))
            .unwrap()
            .claim_contract(flower_cluster::compat::storage_contract())
            .unwrap()
            .unwrap();
    }
    let root = Group::open(0, &dir.join(GROUP_FILE)).unwrap();
    let east = Group::open(42, &data.join(GROUP_FILE)).unwrap();
    StateMachine::register_database(root.engine.store(), catalog::CATALOG_DB).unwrap();
    for cmd in [
        CatalogChange::CreateGroup {
            group: "east".into(),
            uid: 42,
            members: vec![1],
            op: "cg".into(),
        },
        CatalogChange::GroupInitializing {
            group: "east".into(),
            uid: 42,
            founder: 1,
        },
        CatalogChange::GroupActive {
            group: "east".into(),
            uid: 42,
        },
    ] {
        change(&root, cmd);
    }
    (plan, root, east)
}

fn place(root: &Group, owner: &Group, group: &str, db: &str) {
    change(
        root,
        CatalogChange::CreatePartition {
            partition: db.into(),
            group: group.into(),
            op: db.into(),
        },
    );
    owner
        .change_placement(
            db,
            PlacementCommand::Create {
                epoch: 1,
                op: db.into(),
            },
        )
        .unwrap();
    change(
        root,
        CatalogChange::PartitionReady {
            partition: db.into(),
            op: db.into(),
        },
    );
}

fn prepare(group: &mut Group, p: &Participant, value: &[u8]) {
    let patch = Patch {
        failed: false,
        db: p.dbs[0].db.as_bytes().to_vec(),
        versions: vec![],
        records: vec![RecordWrite {
            collection: 1,
            key: b"k".to_vec(),
            value: Some(value.into()),
        }],
        indexes: vec![],
        derived: vec![],
        drops: vec![],
        receipts: vec![],
        result: b"null".to_vec(),
        expected_revision: None,
        base_revision: 0,
    };
    group
        .deliver(TxnCommand::Prepare {
            record: PreparedRecord {
                id: "tx".into(),
                coordinator: "root".into(),
                coordinator_uid: 0,
                dbs: p.dbs.clone(),
                patch: flower_engine::hex::encode(&encode_multi_patch(&[patch]).unwrap()),
                results: vec![],
                prepared_ms: 0,
                reads: None,
            },
        })
        .unwrap();
}

#[test]
fn undecided_or_decided_with_one_participant_pending() {
    for committed in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let (plan, mut root, mut east) = fixture(dir);
        place(&root, &east, "east", "b");
        StateMachine::register_database(root.engine.store(), b"a").unwrap();
        let parts = [("root", 0, "a", 0), ("east", 42, "b", 1)]
            .into_iter()
            .enumerate()
            .map(|(i, (name, uid, db, epoch))| Participant {
                group: name.into(),
                uid,
                dbs: vec![PlacedDb {
                    db: db.into(),
                    epoch,
                    steps: vec![i],
                }],
            })
            .collect::<Vec<_>>();
        let record = CoordinatorRecord {
            id: "tx".into(),
            key: Some("0102".into()),
            participants: parts.clone(),
            steps: 2,
            decision: None,
            results: vec![],
            reason: None,
            details: None,
            code: None,
            finished: vec![],
            commits: vec![],
            complete: false,
            created_ms: 0,
            decided_ms: None,
            completed_ms: None,
        };
        root.deliver(TxnCommand::Begin {
            record: Box::new(record),
        })
        .unwrap();
        prepare(&mut root, &parts[0], b"6");
        prepare(&mut east, &parts[1], b"4");
        if committed {
            root.deliver(TxnCommand::Decide {
                id: "tx".into(),
                decision: Decision::Commit,
                results: vec!["6".into(), "4".into()],
                reason: None,
                details: None,
                code: None,
            })
            .unwrap();
            root.deliver(TxnCommand::Finish {
                id: "tx".into(),
                decision: Decision::Commit,
            })
            .unwrap();
        }
        drop((root, east));
        finalize(&plan, dir).unwrap();
        let root = GroupStore::open(dir.join(GROUP_FILE)).unwrap();
        let east = GroupStore::open(dir.join("groups/east").join(GROUP_FILE)).unwrap();
        let read = root.begin_read().unwrap();
        let record = txn::by_key(&read, "0102").unwrap().unwrap();
        assert!(record.complete);
        assert_eq!(
            record.decision,
            Some(if committed {
                Decision::Commit
            } else {
                Decision::Abort
            })
        );
        for (store, db, val) in [(&root, b"a", b"6"), (&east, b"b", b"4")] {
            let read = store.begin_read().unwrap();
            assert!(!txn::is_locked(&read, db).unwrap());
            assert_eq!(
                read.get_record(db, 1, b"k").unwrap(),
                committed.then(|| val.to_vec())
            );
        }
    }
}

#[test]
fn catalog_cutover_selects_source_or_destination_and_exact_epoch() {
    for cut_over in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let (plan, root, east) = fixture(dir);
        place(&root, &root, "root", "tenant");
        let tx = root.engine.store().begin_write().unwrap();
        tx.put_record(b"tenant", 1, b"k", b"27").unwrap();
        tx.commit().unwrap();
        let change_phase = |phase| {
            change(
                &root,
                CatalogChange::AdvanceMove {
                    partition: "tenant".into(),
                    op: "move".into(),
                    phase,
                },
            )
        };
        change(
            &root,
            CatalogChange::BeginMove {
                bind_group_uids: false,
                partition: "tenant".into(),
                destination: "east".into(),
                op: "move".into(),
            },
        );
        change_phase(MovePhase::Freezing);
        root.change_placement(
            "tenant",
            PlacementCommand::Freeze {
                epoch: 1,
                op: "move".into(),
            },
        )
        .unwrap();
        change_phase(MovePhase::Importing);
        east.change_placement(
            "tenant",
            PlacementCommand::ImportBegin {
                epoch: 2,
                op: "move".into(),
                source: "root".into(),
                stage: Stage::Rest,
                keep: false,
            },
        )
        .unwrap();
        let read = root.engine.store().begin_read().unwrap();
        let page = movement::export_page(&read, b"tenant", None, 1 << 20).unwrap();
        let digest = movement::digest(&read, b"tenant").unwrap().hex();
        drop(read);
        east.change_placement(
            "tenant",
            PlacementCommand::ImportRows {
                epoch: 2,
                op: "move".into(),
                page: 0,
                rows: flower_engine::hex::encode(&movement::encode_changes(&page.changes)),
            },
        )
        .unwrap();
        east.change_placement(
            "tenant",
            PlacementCommand::ImportSeal {
                epoch: 2,
                op: "move".into(),
                revision: 0,
                digest,
            },
        )
        .unwrap();
        if cut_over {
            change_phase(MovePhase::Activating);
        }
        drop((root, east));
        finalize(&plan, dir).unwrap();
        let root = GroupStore::open(dir.join(GROUP_FILE)).unwrap();
        let east = GroupStore::open(dir.join("groups/east").join(GROUP_FILE)).unwrap();
        let catalog = Catalog::read(&root.begin_read().unwrap()).unwrap();
        let p = &catalog.partitions["tenant"];
        assert_eq!(p.status, PartitionStatus::Active);
        assert_eq!(
            (p.owner.as_str(), p.epoch),
            if cut_over { ("east", 2) } else { ("root", 1) }
        );
        for (store, authoritative) in [(&root, !cut_over), (&east, cut_over)] {
            let read = store.begin_read().unwrap();
            assert_eq!(
                read.get_record(b"tenant", 1, b"k").unwrap(),
                authoritative.then(|| b"27".to_vec())
            );
            assert_eq!(
                matches!(
                    placement::read(&read, b"tenant").unwrap(),
                    Some(Placement::Active { .. })
                ),
                authoritative
            );
        }
        if !cut_over {
            let tx = root.begin_write().unwrap();
            catalog::apply(
                &tx,
                &CatalogChange::BeginMove {
                    bind_group_uids: true,
                    partition: "tenant".into(),
                    destination: "east".into(),
                    op: "next".into(),
                },
                200,
            )
            .unwrap()
            .unwrap();
            tx.commit().unwrap();
            let c = Catalog::read(&root.begin_read().unwrap()).unwrap();
            let next = c.partitions["tenant"].movement.as_ref().unwrap();
            let w = east.begin_write().unwrap();
            placement::apply(
                &w,
                b"tenant",
                &PlacementCommand::ImportBegin {
                    epoch: next.epoch,
                    op: next.op.clone(),
                    source: next.source.clone(),
                    stage: Stage::Base,
                    keep: false,
                },
                1,
            )
            .unwrap()
            .0
            .expect("the first new move must be able to import");
        }
    }
}

#[test]
fn pending_move_checks_both_group_uids_and_the_provisional_copy() {
    let dir = tempfile::tempdir().unwrap();
    let (_, root, east) = fixture(dir.path());
    place(&root, &root, "root", "tenant");
    change(
        &root,
        CatalogChange::BeginMove {
            bind_group_uids: true,
            partition: "tenant".into(),
            destination: "east".into(),
            op: "move".into(),
        },
    );
    let catalog = Catalog::read(&root.engine.store().begin_read().unwrap()).unwrap();
    let p = &catalog.partitions["tenant"];
    east.change_placement(
        "tenant",
        PlacementCommand::ImportBegin {
            epoch: 2,
            op: "different attempt".into(),
            source: "root".into(),
            stage: Stage::Base,
            keep: false,
        },
    )
    .unwrap();
    let groups = [("root".to_string(), root), ("east".to_string(), east)].into();
    let mut changed_group = p.clone();
    changed_group
        .movement
        .as_mut()
        .unwrap()
        .group_uids
        .as_mut()
        .unwrap()
        .destination += 1;
    assert!(
        settle_partition(&groups, &changed_group)
            .unwrap_err()
            .contains("identities")
    );
    assert!(
        settle_partition(&groups, p)
            .unwrap_err()
            .contains("destination image")
    );
}

#[test]
fn restored_aborting_move_accepts_the_source_thaw_before_root_acknowledges_it() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (plan, root, east) = fixture(dir);
    place(&root, &root, "root", "tenant");
    change(
        &root,
        CatalogChange::BeginMove {
            bind_group_uids: true,
            partition: "tenant".into(),
            destination: "east".into(),
            op: "move".into(),
        },
    );
    change(
        &root,
        CatalogChange::AbortMove {
            partition: "tenant".into(),
            op: "move".into(),
            reason: "cancelled".into(),
        },
    );
    root.change_placement(
        "tenant",
        PlacementCommand::Thaw {
            epoch: 1,
            op: "move".into(),
            next: 3,
        },
    )
    .unwrap();
    drop((root, east));
    finalize(&plan, dir).unwrap();
    let root = GroupStore::open(dir.join(GROUP_FILE)).unwrap();
    let read = root.begin_read().unwrap();
    let p = &Catalog::read(&read).unwrap().partitions["tenant"];
    assert_eq!(p.owner, "root");
    assert_eq!(
        placement::read(&read, b"tenant").unwrap(),
        Some(Placement::Active { epoch: p.epoch })
    );
}

#[test]
fn refused_if_participant_has_applied_a_commit_outside_the_coordinator_cut() {
    let tmp = tempfile::tempdir().unwrap();
    let (plan, root, mut east) = fixture(tmp.path());
    place(&root, &east, "east", "b");
    let east_part = Participant {
        group: "east".into(),
        uid: 42,
        dbs: vec![PlacedDb {
            db: "b".into(),
            epoch: 1,
            steps: vec![1],
        }],
    };
    prepare(&mut east, &east_part, b"9");
    east.deliver(TxnCommand::Finish {
        id: "tx".into(),
        decision: Decision::Commit,
    })
    .unwrap();
    drop((root, east));
    let failure = finalize(&plan, tmp.path()).unwrap_err();
    assert!(
        failure.contains("finish outside its coordinator cut"),
        "{failure}"
    );
}

#[test]
fn an_orphan_abort_tombstone_survives_without_a_coordinator() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (plan, root, mut east) = fixture(dir);
    place(&root, &east, "east", "b");
    let participant = Participant {
        group: "east".into(),
        uid: 42,
        dbs: vec![PlacedDb {
            db: "b".into(),
            epoch: 1,
            steps: vec![1],
        }],
    };
    prepare(&mut east, &participant, b"9");
    east.deliver(TxnCommand::Finish {
        id: "tx".into(),
        decision: Decision::Abort,
    })
    .unwrap();
    drop((root, east));

    finalize(&plan, dir).unwrap();
    let store = GroupStore::open(dir.join("groups/east").join(GROUP_FILE)).unwrap();
    let read = store.begin_read().unwrap();
    assert_eq!(
        txn::tombstone(&read, "tx").unwrap().unwrap().decision,
        Decision::Abort
    );
    assert!(!txn::is_locked(&read, b"b").unwrap());
    assert!(read.get_record(b"b", 1, b"k").unwrap().is_none());
}

#[test]
fn simultaneous_publication_cannot_replace_a_foreign_empty_directory() {
    let tmp = tempfile::tempdir().unwrap();
    let staged = tmp.path().join("stage");
    let foreign = tmp.path().join("foreign");
    fs::create_dir(&staged).unwrap();
    fs::create_dir(&foreign).unwrap();
    fs::write(staged.join("from-archive"), b"data").unwrap();
    assert!(super::super::publish_directory(&staged, &foreign).is_err());
    assert!(!foreign.join("from-archive").exists());
    assert!(staged.join("from-archive").is_file());
}

#[test]
fn retry_receipt_survives_tombstone_collection_and_a_second_restore() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (plan, mut root, mut east) = fixture(dir);
    place(&root, &east, "east", "b");
    StateMachine::register_database(root.engine.store(), b"a").unwrap();
    let parts = [("root", 0, "a", 0), ("east", 42, "b", 1)]
        .into_iter()
        .enumerate()
        .map(|(i, (name, uid, db, epoch))| Participant {
            group: name.into(),
            uid,
            dbs: vec![PlacedDb {
                db: db.into(),
                epoch,
                steps: vec![i],
            }],
        })
        .collect::<Vec<_>>();
    let record = CoordinatorRecord {
        id: "tx".into(),
        key: Some("fe".into()),
        participants: parts.clone(),
        steps: 2,
        decision: None,
        results: vec![],
        reason: None,
        details: None,
        code: None,
        finished: vec![],
        commits: vec![],
        complete: false,
        created_ms: 0,
        decided_ms: None,
        completed_ms: None,
    };
    root.deliver(TxnCommand::Begin {
        record: Box::new(record),
    })
    .unwrap();
    prepare(&mut root, &parts[0], b"8");
    prepare(&mut east, &parts[1], b"2");
    root.deliver(TxnCommand::Decide {
        id: "tx".into(),
        decision: Decision::Commit,
        results: vec!["8".into(), "2".into()],
        reason: None,
        details: None,
        code: None,
    })
    .unwrap();
    let mut proofs = Vec::new();
    for (g, name) in [(&mut root, "root"), (&mut east, "east")] {
        g.deliver(TxnCommand::Finish {
            id: "tx".into(),
            decision: Decision::Commit,
        })
        .unwrap();
        let tomb = txn::tombstone(&g.engine.store().begin_read().unwrap(), "tx")
            .unwrap()
            .unwrap();
        proofs.push(ParticipantCommit {
            group: name.into(),
            position: tomb.position,
            revisions: tomb.revisions,
            inherited: false,
        });
        g.deliver(TxnCommand::Collect {
            records_before_ms: 0,
            tombstones_before_ms: u64::MAX,
            limit: 10,
        })
        .unwrap();
        assert!(
            txn::tombstone(&g.engine.store().begin_read().unwrap(), "tx")
                .unwrap()
                .is_none()
        );
    }
    root.deliver(TxnCommand::Finished {
        id: "tx".into(),
        groups: vec!["root".into(), "east".into()],
        commits: proofs.clone(),
    })
    .unwrap();
    drop((root, east));
    let failure = finalize(&plan, dir).unwrap_err();
    assert!(
        failure.contains("has not reached its recorded finish"),
        "{failure}"
    );
    for (file, p) in [
        dir.join(GROUP_FILE),
        dir.join("groups/east").join(GROUP_FILE),
    ]
    .into_iter()
    .zip(&proofs)
    {
        let store = GroupStore::open(file).unwrap();
        let write = store.begin_write().unwrap();
        write
            .set_meta_u64(txn::TXN_DB, RESTORE_THROUGH, p.position)
            .unwrap();
        write.commit().unwrap();
    }
    finalize(&plan, dir).unwrap();
    // In the next history these old log positions can be much larger than
    // its current index. The earlier origin already incorporated the commit.
    finalize(&plan, dir).unwrap();
    let store = GroupStore::open(dir.join(GROUP_FILE)).unwrap();
    let read = store.begin_read().unwrap();
    let record = txn::by_key(&read, "fe").unwrap().unwrap();
    assert_eq!(record.results, ["8", "2"]);
    for (commit, original) in record.commits.iter().zip(proofs) {
        assert!(commit.inherited);
        assert_eq!(
            (commit.position, &commit.revisions),
            (original.position, &original.revisions)
        );
    }
}

fn east_keyed_record(id: &str) -> CoordinatorRecord {
    CoordinatorRecord {
        id: id.into(),
        key: Some("fe".into()),
        participants: [("east", 42, "b", 1), ("root", 0, "a", 0)]
            .into_iter()
            .enumerate()
            .map(|(i, (name, uid, db, epoch))| Participant {
                group: name.into(),
                uid,
                dbs: vec![PlacedDb {
                    db: db.into(),
                    epoch,
                    steps: vec![i],
                }],
            })
            .collect(),
        steps: 2,
        decision: None,
        results: vec![],
        reason: None,
        details: None,
        code: None,
        finished: vec![],
        commits: vec![],
        complete: false,
        created_ms: 0,
        decided_ms: None,
        completed_ms: None,
    }
}

fn collect_original_receipt(dir: &Path) -> u64 {
    let now = flower_cluster::txn::KEEP_RECORDS.as_millis() as u64 + 1;
    for (uid, file) in [
        (0, dir.join(GROUP_FILE)),
        (42, dir.join("groups/east").join(GROUP_FILE)),
    ] {
        let mut group = Group::open(uid, &file).unwrap();
        let write = group.engine.store().begin_write().unwrap();
        StateMachine::advance_expiry_clock(&write, now).unwrap();
        write.commit().unwrap();
        group.clock = now;
        group
            .deliver(TxnCommand::Collect {
                records_before_ms: 1,
                tombstones_before_ms: 1,
                limit: 16,
            })
            .unwrap();
    }
    now
}

#[test]
fn a_new_local_reply_supersedes_a_collected_distributed_reply_on_second_restore() {
    use flower_cluster::txn::restored_receipt_key;
    use flower_engine::retry::{Outcome, Receipt, unscoped_identity_key};

    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (plan, root, mut east) = fixture(dir);
    place(&root, &east, "east", "b");
    east.deliver(TxnCommand::Begin {
        record: Box::new(east_keyed_record("original")),
    })
    .unwrap();
    drop((root, east));
    finalize(&plan, dir).unwrap();
    collect_original_receipt(dir);

    let local = Receipt {
        result: Some(Outcome::Value(b"[3,3]".to_vec())),
        fingerprint: [0; 32],
        floor: 0,
        expires_at: 0,
        committed: None,
    }
    .encode()
    .unwrap();
    let identity = unscoped_identity_key(&[0xfe]);
    let east_file = dir.join("groups/east").join(GROUP_FILE);
    {
        let east = GroupStore::open(&east_file).unwrap();
        let write = east.begin_write().unwrap();
        write.put_receipt(b"b", &identity, &local).unwrap();
        write.commit().unwrap();
    }

    finalize(&plan, dir).unwrap();
    let root = GroupStore::open(dir.join(GROUP_FILE)).unwrap();
    let read = root.begin_read().unwrap();
    let address = restored_receipt_key(b"b", &[0xfe]);
    assert!(read.meta(txn::TXN_DB, &address).unwrap().is_none());
    assert_eq!(read.meta_u64(txn::TXN_DB, txn::RESTORED_UNTIL).unwrap(), 0);
    let east = GroupStore::open(east_file).unwrap();
    assert_eq!(
        east.begin_read()
            .unwrap()
            .get_receipt(b"b", &identity)
            .unwrap(),
        Some(local)
    );
}

#[test]
fn expired_inherited_receipt_does_not_remove_a_new_outcome_for_the_same_key() {
    use flower_cluster::txn::restored_receipt_key;

    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (plan, root, mut east) = fixture(dir);
    place(&root, &east, "east", "b");
    StateMachine::register_database(root.engine.store(), b"a").unwrap();
    let mut record = east_keyed_record("original");
    east.deliver(TxnCommand::Begin {
        record: Box::new(record.clone()),
    })
    .unwrap();
    drop((root, east));
    // The first restore aborts the undecided transaction and indexes its reply.
    finalize(&plan, dir).unwrap();
    let address = restored_receipt_key(b"b", &[0xfe]);
    let read_reply = || {
        let root = GroupStore::open(dir.join(GROUP_FILE)).unwrap();
        let read = root.begin_read().unwrap();
        read.meta(txn::TXN_DB, &address)
            .unwrap()
            .map(|bytes| serde_json::from_slice::<CoordinatorRecord>(&bytes).unwrap())
    };
    assert_eq!(
        read_reply()
            .expect("first restore indexed the original reply")
            .id,
        "original"
    );

    // A real collector removes expired coordinator records and tombstones.
    // The inherited index is still present when the same caller key is reused.
    let now = collect_original_receipt(dir);
    let mut east = Group::open(42, &dir.join("groups/east").join(GROUP_FILE)).unwrap();
    record.id = "reused".into();
    east.deliver(TxnCommand::Begin {
        record: Box::new(record),
    })
    .unwrap();
    east.deliver(TxnCommand::Decide {
        id: "reused".into(),
        decision: Decision::Abort,
        results: vec![],
        reason: Some("new refusal".into()),
        details: None,
        code: None,
    })
    .unwrap();
    drop(east);

    finalize(&plan, dir).unwrap();
    let reply = read_reply().expect("second restore must preserve the new reply");
    assert_eq!(reply.id, "reused");
    assert_eq!(reply.reason.as_deref(), Some("new refusal"));
    assert_eq!(reply.completed_ms, Some(now));
}

#[test]
fn an_unrelated_root_clock_cannot_expire_the_east_coordinators_only_receipt() {
    use flower_cluster::txn::{KEEP_RECORDS, restored_receipt_key, restored_until};
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (plan, root, mut east) = fixture(dir);
    place(&root, &east, "east", "b");
    StateMachine::register_database(root.engine.store(), b"a").unwrap();

    let east_time = 100;
    for (group, clock) in [
        (&east, east_time),
        (&root, east_time + 2 * KEEP_RECORDS.as_millis() as u64),
    ] {
        let write = group.engine.store().begin_write().unwrap();
        StateMachine::advance_expiry_clock(&write, clock).unwrap();
        write.commit().unwrap();
    }
    east.clock = east_time;
    east.deliver(TxnCommand::Begin {
        record: Box::new(east_keyed_record("held")),
    })
    .unwrap();
    drop((root, east));

    finalize(&plan, dir).unwrap();
    let root = GroupStore::open(dir.join(GROUP_FILE)).unwrap();
    let read = root.begin_read().unwrap();
    let address = restored_receipt_key(b"b", &[0xfe]);
    let bytes = read
        .meta(txn::TXN_DB, &address)
        .unwrap()
        .expect("root must retain the east receipt");
    let reply: CoordinatorRecord = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(reply.id, "held");
    assert_eq!(reply.completed_ms, Some(east_time));
    assert_eq!(
        read.meta_u64(txn::TXN_DB, txn::RESTORED_UNTIL).unwrap(),
        restored_until(&reply)
    );
}

fn reservation(group: &Group) -> u64 {
    Catalog::read(&group.engine.store().begin_read().unwrap())
        .unwrap()
        .groups["east"]
        .receipt_drain
        .as_ref()
        .unwrap()
        .revision
}

fn drain_outcome(group: &Group) -> txn::DrainOutcome {
    let read = group.engine.store().begin_read().unwrap();
    serde_json::from_slice(
        &read
            .meta(txn::TXN_DB, txn::RECEIPT_DRAIN_ROW)
            .unwrap()
            .unwrap(),
    )
    .unwrap()
}

fn reserve() -> CatalogChange {
    CatalogChange::ReserveReceiptDrain {
        group: "east".into(),
        op: "retire".into(),
    }
}

fn finish(revision: u64, terminal: Option<u64>) -> CatalogChange {
    CatalogChange::FinishReceiptDrain {
        group: "east".into(),
        op: "retire".into(),
        uid: 42,
        revision,
        terminal,
    }
}

#[test]
fn receipt_drain_replays_the_old_refusal_and_fences_delayed_starts() {
    let tmp = tempfile::tempdir().unwrap();
    let (_, root, mut east) = fixture(tmp.path());
    let mut retained = east_keyed_record("previous-key");
    retained.complete = true;
    retained.decision = Some(Decision::Abort);
    retained.completed_ms = Some(10);
    east.deliver(TxnCommand::Begin {
        record: Box::new(retained),
    })
    .unwrap();
    change(&root, reserve());
    let first = reservation(&root);
    let seal = |revision| TxnCommand::DrainReceipts { uid: 42, revision };
    east.deliver(seal(first)).unwrap();
    let denied = drain_outcome(&east);
    assert!(
        denied
            .refusal
            .as_ref()
            .unwrap()
            .contains("retained idempotency keys")
    );
    change(&root, finish(first, None));
    east.deliver(TxnCommand::Collect {
        records_before_ms: 11,
        tombstones_before_ms: 0,
        limit: 1,
    })
    .unwrap();
    change(&root, reserve());
    let second = reservation(&root);
    assert!(second > first);
    east.deliver(seal(first)).unwrap();
    assert_eq!(drain_outcome(&east), denied);
    let tx = root.engine.store().begin_write().unwrap();
    assert!(
        catalog::apply(&tx, &finish(first, Some(99)), 100)
            .unwrap()
            .is_err()
    );
    assert!(
        catalog::apply(
            &tx,
            &CatalogChange::CreatePartition {
                group: "east".into(),
                partition: "new".into(),
                op: "stale-placement".into(),
            },
            100
        )
        .unwrap()
        .is_err()
    );
    drop(tx);
    east.deliver(seal(second)).unwrap();
    let proof = drain_outcome(&east);
    assert_eq!(proof.refusal, None);
    assert!(proof.position > denied.position);
    assert!(east.deliver(seal(first)).is_err());
    assert!(
        east.deliver(TxnCommand::Begin {
            record: Box::new(east_keyed_record("delayed"))
        })
        .unwrap_err()
        .contains("sealed for removal")
    );
    change(&root, finish(second, Some(proof.position)));
    let catalog = Catalog::read(&root.engine.store().begin_read().unwrap()).unwrap();
    assert!(catalog.groups["east"].receipt_drain_proven());
}

#[test]
fn receipt_drain_intermediate_cut_reopens_and_completed_proof_survives() {
    for stage in 0..3 {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let (mut plan, root, mut east) = fixture(dir);
        change(&root, reserve());
        let revision = reservation(&root);
        let mut terminal = None;
        if stage > 0 {
            east.deliver(TxnCommand::DrainReceipts { uid: 42, revision })
                .unwrap();
            let proof = drain_outcome(&east);
            let write = east.engine.store().begin_write().unwrap();
            write
                .set_meta_u64(txn::TXN_DB, RESTORE_THROUGH, proof.position)
                .unwrap();
            write.commit().unwrap();
            terminal = Some(proof.position);
        }
        if stage == 2 {
            change(&root, finish(revision, terminal));
            plan.groups.retain(|group| group.group.is_root());
        }
        drop((root, east));
        finalize(&plan, dir).unwrap();
        let root = GroupStore::open(dir.join(GROUP_FILE)).unwrap();
        let catalog = Catalog::read(&root.begin_read().unwrap()).unwrap();
        let entry = &catalog.groups["east"];
        if stage == 2 {
            assert!(entry.receipt_drain_proven());
            assert_eq!(entry.receipt_drain.as_ref().unwrap().terminal, terminal);
        } else {
            assert_eq!(entry.status, GroupStatus::Active);
            assert!(entry.receipt_drain.is_none());
            let mut east = Group::open(42, &dir.join("groups/east").join(GROUP_FILE)).unwrap();
            assert!(
                east.engine
                    .store()
                    .begin_read()
                    .unwrap()
                    .meta(txn::TXN_DB, txn::RECEIPT_DRAIN_ROW)
                    .unwrap()
                    .is_none()
            );
            east.deliver(TxnCommand::Begin {
                record: Box::new(east_keyed_record("new-history")),
            })
            .unwrap();
        }
    }
}
