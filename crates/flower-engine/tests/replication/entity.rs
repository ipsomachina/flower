//! Exercise the writer, receipt and physical-copy boundaries using real redb files.
use super::*;
use flower_engine::{movement, placement};
use flower_sdk::EntityVersion;

const DB: &[u8] = b"db";

fn read_version(engine: &Engine, key: &str) -> EntityVersion {
    let Value::Object(row) = engine
        .invoke_query(DB, "app", "edit", &s(key), &CallOptions::default())
        .unwrap()
    else {
        panic!("missing row")
    };
    let Value::String(token) = &row["version"] else {
        panic!("expected a string validator")
    };
    EntityVersion(token.clone())
}

fn conditional(version: &EntityVersion, key: &str, id: u8) -> MutationOptions {
    let mut options = retry_options(&[id], id);
    options.expected_entity_version = Some(version.clone());
    options.retry.as_mut().unwrap().fingerprint =
        flower_engine::retention::request_fingerprint_with_entity(
            "app",
            "save",
            &s(key),
            None,
            Some(version),
        )
        .unwrap();
    options
}

fn prepare(engine: &mut Engine, name: &str, args: &Value, options: &MutationOptions) -> Vec<u8> {
    unwrap_patch(
        engine
            .prepare_mutation(DB, "app", name, args, options)
            .unwrap(),
    )
    .patch
}

fn seed(engine: &mut Engine, key: &str) {
    engine
        .invoke_mutation(DB, "app", "put", &put_args(key, 1.0), &default_mutation())
        .unwrap();
}

#[test]
fn an_inactive_fallback_expires_on_activation_and_active_reads_remain_row_scoped() {
    let (mut engine, path) = setup("guard-activation-watch");
    let write = engine.store().begin_write().unwrap();
    let collection = write.intern_id(DB, b"app\0cells").unwrap().unwrap();
    write
        .put_record(DB, collection, br#""a""#, br#"{"v":1}"#)
        .unwrap();
    write.commit().unwrap();
    // A replayed v7 commit anchors the change journal of this existing database.
    let encoded = prepare(&mut engine, "noop", &Value::Null, &default_mutation());
    let mut legacy = flower_engine::patch::decode_patch(&encoded).unwrap();
    legacy.entity = Default::default();
    let legacy = flower_engine::patch::encode_patch(&legacy).unwrap();
    engine.apply_patch(&legacy, 1).unwrap().result.unwrap();

    let args = s("a");
    let call = CallOptions::default();
    let reader = engine.reader();
    let watch = || {
        let view = reader.view().unwrap();
        let admission = view
            .authorize(DB, "app", "edit_fallback", &args, &call)
            .unwrap();
        let (value, certificate) = view.query_certified(DB, &admission, &args, &call).unwrap();
        (value, view.anchor(DB).unwrap().unwrap(), certificate)
    };
    let (fallback, before, inactive) = watch();
    assert_eq!(fallback, Value::Null);
    let no_op = prepare(&mut engine, "noop", &Value::Null, &default_mutation());
    engine.apply_patch(&no_op, 2).unwrap().result.unwrap();
    let revision = reader.revision(DB).unwrap();
    assert!(!reader.unchanged(DB, before, revision, &inactive));
    let (row, active, exact) = watch();
    assert!(row.as_object().unwrap()["version"].as_str().is_some());
    let other = prepare(&mut engine, "put", &put_args("b", 2.0), &default_mutation());
    engine.apply_patch(&other, 3).unwrap().result.unwrap();
    assert!(reader.unchanged(DB, active, reader.revision(DB).unwrap(), &exact));
    let hits = reader.query_cache_stats().hits;
    assert_eq!(watch().0, row);
    assert!(reader.query_cache_stats().hits > hits);
    drop(reader);
    teardown(engine, path);
}

#[test]
fn direct_storage_deletion_invalidates_a_cached_versioned_query() {
    let (mut engine, path) = setup("guard-storage-delete");
    let patch = prepare(&mut engine, "put", &put_args("a", 1.0), &default_mutation());
    engine.apply_patch(&patch, 1).unwrap().result.unwrap();
    let reader = engine.reader();
    let args = s("a");
    let call = CallOptions::default();
    let shown = || {
        let view = reader.view().unwrap();
        let admission = view
            .authorize(DB, "app", "edit_fallback", &args, &call)
            .unwrap();
        view.query_certified(DB, &admission, &args, &call)
            .unwrap()
            .0
    };
    let original = shown();
    let hits = reader.query_cache_stats().hits;
    assert_eq!(shown(), original);
    assert!(reader.query_cache_stats().hits > hits);

    let write = engine.store().begin_write().unwrap();
    let collection = write.intern_id(DB, b"app\0cells").unwrap().unwrap();
    assert!(write.delete_record(DB, collection, br#""a""#).unwrap());
    write.commit().unwrap();
    assert_eq!(shown(), Value::Null);
    let write = engine.store().begin_write().unwrap();
    write
        .put_record(DB, collection, br#""a""#, br#"{"v":1}"#)
        .unwrap();
    write.commit().unwrap();
    assert_ne!(shown(), original);
    drop(reader);
    teardown(engine, path);
}

#[test]
fn an_outer_guard_survives_nested_rollback_and_nested_binding_cannot_commit() {
    let (mut engine, path) = setup("guard-outer-binding");
    seed(&mut engine, "a");
    let original = read_version(&engine, "a");
    let options = MutationOptions {
        expected_entity_version: Some(original.clone()),
        ..Default::default()
    };
    let args = s("a");
    for replicated in [false, true] {
        let refusal = if replicated {
            engine
                .prepare_mutation(DB, "app", "nested_save", &args, &options)
                .unwrap_err()
        } else {
            engine
                .invoke_mutation(DB, "app", "nested_save", &args, &options)
                .unwrap_err()
        };
        assert_eq!(refusal.code, "INVALID_INVOCATION");
        assert_eq!(read_version(&engine, "a"), original);
        assert_eq!(read_cell(&engine, "a-fees"), Value::Null);
    }

    let winner = prepare(&mut engine, "outer_save", &args, &options);
    let competitor = prepare(&mut engine, "outer_save", &args, &options);
    assert_eq!(
        engine.apply_patch(&winner, 1).unwrap().result.unwrap(),
        s("saved")
    );
    assert_eq!(
        engine
            .apply_patch(&competitor, 2)
            .unwrap()
            .result
            .unwrap_err()
            .code,
        "stale_entity"
    );
    assert_eq!(read_cell(&engine, "a"), n(3.0));
    assert_eq!(read_cell(&engine, "a-fees"), n(10.0));
    assert_eq!(read_cell(&engine, "inner-fees"), Value::Null);
    teardown(engine, path);
}

#[test]
fn an_ambiguous_v1_receipt_applies_but_cannot_be_disclosed_or_reexecuted() {
    let (mut engine, path) = setup("guard-old-receipt");
    seed(&mut engine, "a");
    let version = read_version(&engine, "a");
    let options = conditional(&version, "a", 19);
    let args = s("a");
    let current = prepare(&mut engine, "save", &args, &options);
    let mut legacy = flower_engine::patch::decode_patch(&current).unwrap();
    // In 833c388 the last 32 bytes of an unredacted target's trailer were
    // the public command fingerprint. Format and scoped identity are unchanged.
    let encoded = &mut legacy.receipts[0].1;
    let offset = encoded.len() - 32;
    let public = options.retry.as_ref().unwrap().fingerprint;
    assert_ne!(encoded[offset..], public);
    encoded[offset..].copy_from_slice(&public);
    let old = flower_engine::patch::encode_patch(&legacy).unwrap();
    let result = engine.apply_patch(&old, 1).unwrap();
    assert!(result.receipt_recorded);
    assert_eq!(result.result.unwrap(), s("saved"));
    for read_only in [false, true] {
        let refusal = if read_only {
            engine
                .replay_entity_mutation(DB, "app", "save", &args, &options)
                .unwrap_err()
        } else {
            engine
                .invoke_mutation(DB, "app", "save", &args, &options)
                .unwrap_err()
        };
        assert_eq!(refusal.code, "outcome_unavailable");
    }
    let duplicate = engine.apply_patch(&current, 2).unwrap();
    assert!(duplicate.duplicate);
    assert_eq!(
        duplicate.result.unwrap_err().code,
        flower_engine::entity::REPLAY_REQUIRED
    );
    assert_eq!(read_cell(&engine, "a-fees"), n(10.0));
    teardown(engine, path);
}

#[test]
fn apply_time_duplicates_require_current_admission_for_success_and_conflict() {
    for stale in [false, true] {
        let (mut engine, path) = setup(if stale {
            "duplicate-stale"
        } else {
            "duplicate-success"
        });
        seed(&mut engine, "a");
        let version = read_version(&engine, "a");
        let options = conditional(&version, "a", 9);
        let args = s("a");
        let unknown = engine
            .replay_entity_mutation(DB, "app", "save", &args, &options)
            .unwrap_err();
        assert_eq!(unknown.code, "outcome_unavailable");
        let original = prepare(&mut engine, "save", &args, &options);
        let duplicate = prepare(&mut engine, "save", &args, &options);
        if stale {
            seed(&mut engine, "a");
        }
        let first = engine.apply_patch(&original, 1).unwrap();
        assert!(first.receipt_recorded);
        if stale {
            assert_eq!(first.result.as_ref().unwrap_err().code, "stale_entity");
        } else {
            assert_eq!(first.result.as_ref().unwrap(), &s("saved"));
        }
        let repeated = engine.apply_patch(&duplicate, 2).unwrap();
        assert!(repeated.duplicate);
        assert!(repeated.replayed_position.is_none());
        assert!(!repeated.receipt_recorded);
        let signal = repeated.result.unwrap_err();
        assert_eq!(signal.code, flower_engine::entity::REPLAY_REQUIRED);
        assert!(signal.details.is_none());

        let (decision, location) = engine
            .replay_entity_mutation(DB, "app", "save", &args, &options)
            .unwrap();
        assert_eq!(decision, first.result);
        assert_eq!(location.unwrap().position, 1);
        assert_eq!(
            read_cell(&engine, "a-fees"),
            if stale { Value::Null } else { n(10.0) }
        );
        teardown(engine, path);
    }
}

#[test]
fn batch_rechecks_prepared_competitors_and_preserves_receipts_on_a_second_member() {
    let (mut leader, path) = setup("guard-batch");
    let (mut follower, other_path) = setup("guard-batch-follower");
    for (position, key) in [(1, "a"), (2, "b")] {
        let patch = prepare(&mut leader, "put", &put_args(key, 1.0), &default_mutation());
        for engine in [&mut leader, &mut follower] {
            engine
                .apply_patch(&patch, position)
                .unwrap()
                .result
                .unwrap();
        }
    }
    let a = read_version(&leader, "a");
    let b = read_version(&leader, "b");
    assert_eq!(a, read_version(&follower, "a"));
    let first = conditional(&a, "a", 1);
    let competitor = conditional(&a, "a", 2);
    let other = conditional(&b, "b", 3);
    // Pause all three after preparation. Every checker sees the original
    // snapshot; all three installs share the same redb transaction.
    let patches = [
        prepare(&mut leader, "save", &s("a"), &first),
        prepare(&mut leader, "save", &s("b"), &other),
        prepare(&mut leader, "save", &s("a"), &competitor),
    ];
    for engine in [&mut leader, &mut follower] {
        let checked = patches
            .iter()
            .map(|p| engine.check_patch(p, 3).unwrap())
            .collect::<Vec<_>>();
        let w = engine.store().begin_write().unwrap();
        for (i, p) in checked.iter().enumerate() {
            let result = engine.commit_patch(&w, p, 3, 0).unwrap();
            assert!(result.receipt_recorded);
            if i == 2 {
                let err = result.result.unwrap_err();
                assert_eq!(err.code, "stale_entity");
                assert!(err.details.is_none());
            } else {
                assert_eq!(result.revision, 3 + i as u64);
                assert_eq!(result.result.unwrap(), s("saved"));
            }
        }
        w.commit().unwrap();
        assert_eq!(read_cell(engine, "a-fees"), n(10.0));
        assert_eq!(read_cell(engine, "b-fees"), n(10.0));
        assert_ne!(a, read_version(engine, "a"));
        match engine
            .prepare_mutation(DB, "app", "save", &s("a"), &competitor)
            .unwrap()
        {
            PrepareOutcome::Replayed(Err(e), Some(c)) => {
                assert_eq!(e.code, "stale_entity");
                assert_eq!(c.position, 3);
            }
            _ => panic!("recorded conflict was lost"),
        }
        match engine
            .prepare_mutation(DB, "app", "save", &s("a"), &first)
            .unwrap()
        {
            PrepareOutcome::Replayed(Ok(result), Some(c)) => {
                assert_eq!(result, s("saved"));
                assert_eq!(c.revision, 3);
            }
            _ => panic!("recorded success was lost"),
        }
    }
    assert_eq!(read_version(&leader, "b"), read_version(&follower, "b"));
    teardown(leader, path);
    teardown(follower, other_path);
}

#[test]
fn legacy_rows_activate_lazily_and_recreation_never_reuses_the_zero_stamp() {
    let (mut engine, path) = setup("legacy-entity");
    let w = engine.store().begin_write().unwrap();
    let collection = w.intern_id(DB, b"app\0cells").unwrap().unwrap();
    w.put_record(DB, collection, br#""a""#, br#"{"v":1}"#)
        .unwrap();
    w.commit().unwrap();
    let (header, mut old_snapshot) = snapshot::encode_snapshot(engine.store(), DB).unwrap();
    old_snapshot[0] = 1;
    assert!(snapshot::apply_snapshot(engine.store(), &header, &old_snapshot).is_err());
    let imported = snapshot::restore_unstamped_snapshot(engine.store(), &header, &old_snapshot[..]);
    assert_eq!(imported.is_ok(), snapshot::CAN_IMPORT_UNSTAMPED);
    assert_eq!(
        engine
            .invoke_query(DB, "app", "edit", &s("a"), &CallOptions::default())
            .unwrap_err()
            .code,
        "entity_versions_inactive"
    );
    engine
        .invoke_mutation(DB, "app", "noop", &Value::Null, &default_mutation())
        .unwrap();
    let original = read_version(&engine, "a");
    seed(&mut engine, "b");
    assert_eq!(original, read_version(&engine, "a"));
    let wrong = MutationOptions {
        expected_entity_version: Some(original.clone()),
        ..Default::default()
    };
    assert_eq!(
        engine
            .invoke_mutation(DB, "app", "wrong", &s("a"), &wrong)
            .unwrap_err()
            .code,
        "entity_target_required"
    );
    assert_eq!(read_cell(&engine, "a-fees"), Value::Null);
    assert_eq!(
        engine
            .invoke_mutation(DB, "app", "save", &s("b"), &wrong)
            .unwrap_err()
            .code,
        "stale_entity"
    );
    engine
        .invoke_mutation(DB, "app", "recreate", &s("a"), &default_mutation())
        .unwrap();
    assert_ne!(original, read_version(&engine, "a"));
    assert_eq!(
        engine
            .invoke_mutation(DB, "app", "save", &s("a"), &wrong)
            .unwrap_err()
            .code,
        "stale_entity"
    );
    assert_eq!(read_cell(&engine, "a-fees"), Value::Null);
    teardown(engine, path);
}

#[test]
fn an_open_guarded_edit_survives_snapshot_of_both_stamp_encodings() {
    use flower_engine::storage::{SnapshotTable, codec::pack_value, keys::encode_record_key};

    for fixed_header in [true, false] {
        let (mut original, path) = setup("fixed-form-source");
        seed(&mut original, "a");
        let open = read_version(&original, "a");
        if fixed_header {
            let write = original.store().begin_write().unwrap();
            let collection = write.intern_id(DB, b"app\0cells").unwrap().unwrap();
            let key = br#""a""#;
            let address = encode_record_key(DB, collection, key).unwrap();
            let value = write.get_record(DB, collection, key).unwrap().unwrap();
            let revision = write.meta_u64(DB, meta::REVISION).unwrap();
            let mut fixed = vec![0xff; 4];
            fixed.extend_from_slice(&revision.to_be_bytes());
            fixed.extend_from_slice(&pack_value(&value));
            write
                .put_db_raw(SnapshotTable::Records, &address, &fixed)
                .unwrap();
            write.commit().unwrap();
        }
        let (header, mut bytes) = snapshot::encode_snapshot(original.store(), DB).unwrap();
        let current = bytes[0];
        let (mut upgraded, other_path) = setup("fixed-form-upgraded");
        for unsupported in [7, 8, 9, 10, 11] {
            bytes[0] = unsupported;
            assert!(snapshot::apply_snapshot(upgraded.store(), &header, &bytes).is_err());
        }
        bytes[0] = current;
        snapshot::apply_snapshot(upgraded.store(), &header, &bytes).unwrap();
        assert_eq!(read_version(&upgraded, "a"), open);

        let options = MutationOptions {
            expected_entity_version: Some(open.clone()),
            ..Default::default()
        };
        assert_eq!(
            upgraded
                .invoke_mutation(DB, "app", "save", &s("a"), &options)
                .unwrap(),
            s("saved")
        );
        assert_ne!(read_version(&upgraded, "a"), open);
        assert_eq!(
            upgraded
                .invoke_mutation(DB, "app", "save", &s("a"), &options)
                .unwrap_err()
                .code,
            "stale_entity"
        );
        teardown(original, path);
        teardown(upgraded, other_path);
    }
}

#[test]
fn moving_copies_the_validator_but_restoring_at_the_same_revision_rotates_it() {
    let (mut source, path) = setup("entity-history");
    seed(&mut source, "a");
    let cut = snapshot::encode_snapshot(source.store(), DB).unwrap();
    let at_cut = read_version(&source, "a");
    let (mut destination, other_path) = setup("entity-history-destination");
    let read = source.store().begin_read().unwrap();
    let mut cursor = None;
    let mut digest = movement::Digest::default();
    loop {
        let page = movement::export_page(&read, DB, cursor.as_ref(), 128).unwrap();
        let write = destination.store().begin_write().unwrap();
        movement::apply_changes(&write, DB, &page.changes, &mut digest).unwrap();
        write.commit().unwrap();
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    drop(read);
    let w = destination.store().begin_write().unwrap();
    placement::label(&w, DB, 31).unwrap();
    w.commit().unwrap();
    assert_eq!(at_cut, read_version(&destination, "a"));
    seed(&mut source, "a");
    let later = read_version(&source, "a");
    let later_revision = revision(&source, DB);
    assert_ne!(later, at_cut);
    snapshot::apply_snapshot(destination.store(), &cut.0, &cut.1).unwrap();
    let w = destination.store().begin_write().unwrap();
    placement::forget_lineage(&w, DB).unwrap();
    w.set_meta_u64(DB, meta::HISTORY_INCARNATION, 0).unwrap();
    placement::label(&w, DB, 52).unwrap();
    w.commit().unwrap();
    assert_ne!(at_cut, read_version(&destination, "a"));
    seed(&mut destination, "a");
    assert_eq!(revision(&destination, DB), later_revision);
    assert_ne!(read_version(&destination, "a"), later);
    let wrong = MutationOptions {
        expected_entity_version: Some(later),
        ..Default::default()
    };
    assert_eq!(
        destination
            .invoke_mutation(DB, "app", "save", &s("a"), &wrong)
            .unwrap_err()
            .code,
        "stale_entity"
    );
    teardown(source, path);
    teardown(destination, other_path);
}

#[test]
fn application_failure_cannot_claim_a_proven_conflict() {
    let (mut engine, path) = setup("guard-counterfeit");
    seed(&mut engine, "a");
    let options = MutationOptions {
        expected_entity_version: Some(read_version(&engine, "a")),
        idempotency_key: Some(b"known".to_vec()),
        ..Default::default()
    };
    for _ in 0..2 {
        let failure = engine
            .invoke_mutation(DB, "app", "counterfeit", &s("a"), &options)
            .unwrap_err();
        assert_eq!(failure.code, "application_error");
        assert!(failure.details.is_none());
    }
    teardown(engine, path);
}

#[test]
fn index_backfill_preserves_the_token_and_a_readded_collection_rejects_it() {
    let (mut engine, path) = setup("guard-reindex");
    seed(&mut engine, "a");
    let original = read_version(&engine, "a");
    let mut indexed = cells_manifest();
    let Value::Object(manifest) = &mut indexed else {
        unreachable!()
    };
    let Value::Array(collections) = manifest.get_mut("collections").unwrap() else {
        unreachable!()
    };
    let Value::Object(definition) = &mut collections[0] else {
        unreachable!()
    };
    definition.insert(
        "indexes".into(),
        arr(vec![index("rebuilt_by_v", vec!["v"])]),
    );
    engine
        .deploy(
            DB,
            "app",
            [2; 32],
            b"v2",
            &indexed,
            Box::new(cells_runtime()),
        )
        .unwrap();
    assert_eq!(original, read_version(&engine, "a"));
    let mut removed = indexed.clone();
    let Value::Object(manifest) = &mut removed else {
        unreachable!()
    };
    manifest.insert("collections".into(), arr(vec![]));
    engine
        .deploy(
            DB,
            "app",
            [3; 32],
            b"empty",
            &removed,
            Box::new(cells_runtime()),
        )
        .unwrap();
    engine
        .deploy(
            DB,
            "app",
            [2; 32],
            b"v2",
            &indexed,
            Box::new(cells_runtime()),
        )
        .unwrap();
    assert_eq!(
        engine
            .invoke_query(DB, "app", "edit", &s("a"), &CallOptions::default())
            .unwrap(),
        Value::Null
    );
    seed(&mut engine, "a");
    assert_ne!(original, read_version(&engine, "a"));
    let old = MutationOptions {
        expected_entity_version: Some(original),
        ..Default::default()
    };
    assert_eq!(
        engine
            .invoke_mutation(DB, "app", "save", &s("a"), &old)
            .unwrap_err()
            .code,
        "stale_entity"
    );
    teardown(engine, path);
}

#[test]
fn restored_history_never_reactivates_its_old_first_proposal() {
    let (mut engine, path) = setup("guard-suspend");
    let patch = prepare(&mut engine, "put", &put_args("a", 1.0), &default_mutation());
    engine.apply_patch(&patch, 1).unwrap().result.unwrap();
    let original = read_version(&engine, "a");
    let w = engine.store().begin_write().unwrap();
    placement::forget_lineage(&w, DB).unwrap();
    w.commit().unwrap();
    engine.apply_patch(&patch, 2).unwrap().result.unwrap();
    assert_eq!(
        engine
            .invoke_query(DB, "app", "edit", &s("a"), &CallOptions::default())
            .unwrap_err()
            .code,
        "entity_versions_inactive"
    );
    let w = engine.store().begin_write().unwrap();
    placement::label(&w, DB, 13).unwrap();
    w.commit().unwrap();
    assert_ne!(original, read_version(&engine, "a"));
    teardown(engine, path);
}

#[test]
fn sibling_restores_with_the_same_incarnation_and_revision_have_independent_versions() {
    for active in [true, false] {
        let (mut original, path) = setup("guard-sibling-source");
        let patch = prepare(
            &mut original,
            "put",
            &put_args("a", 1.0),
            &default_mutation(),
        );
        if active {
            original.apply_patch(&patch, 1).unwrap().result.unwrap();
        }
        let cut = snapshot::encode_snapshot(original.store(), DB).unwrap();
        let mut versions = Vec::new();
        // Two independent recoveries and a second member replaying the first.
        for salt in [[1; 32], [2; 32], [1; 32]] {
            let (mut branch, restored_path) = setup("guard-sibling");
            snapshot::apply_snapshot(branch.store(), &cut.0, &cut.1).unwrap();
            let write = branch.store().begin_write().unwrap();
            flower_engine::replication::register(&write, DB).unwrap();
            placement::forget_lineage(&write, DB).unwrap();
            flower_engine::replication::establish_history(&write, 71, Some(&salt)).unwrap();
            // The identical delayed activation from the source can reach every branch.
            write.commit().unwrap();
            if !active {
                branch.apply_patch(&patch, 1).unwrap().result.unwrap();
            }
            assert_eq!(revision(&branch, DB), 1);
            assert_eq!(read_cell(&branch, "a"), n(1.0));
            versions.push(read_version(&branch, "a"));
            teardown(branch, restored_path);
        }
        assert_ne!(versions[0], versions[1]);
        assert_eq!(versions[0], versions[2]);
        teardown(original, path);
    }
}

#[test]
fn restoring_an_inactive_database_separates_a_delayed_activation_from_the_fork() {
    for label_first in [true, false] {
        let (mut original, path) = setup("guard-before-activation");
        let (mut branch, branch_path) = setup("guard-fork-before-activation");
        let cut = snapshot::encode_snapshot(original.store(), DB).unwrap();
        let patch = prepare(
            &mut original,
            "put",
            &put_args("a", 1.0),
            &default_mutation(),
        );
        original.apply_patch(&patch, 1).unwrap().result.unwrap();
        let previous = read_version(&original, "a");

        snapshot::apply_snapshot(branch.store(), &cut.0, &cut.1).unwrap();
        let w = branch.store().begin_write().unwrap();
        placement::forget_lineage(&w, DB).unwrap();
        if label_first {
            placement::label(&w, DB, 96).unwrap();
        }
        w.commit().unwrap();
        branch.apply_patch(&patch, 1).unwrap().result.unwrap();
        if !label_first {
            assert!(
                branch
                    .invoke_query(DB, "app", "edit", &s("a"), &CallOptions::default())
                    .is_err()
            );
            let w = branch.store().begin_write().unwrap();
            placement::label(&w, DB, 96).unwrap();
            w.commit().unwrap();
        }
        assert_eq!(revision(&original, DB), revision(&branch, DB));
        assert_ne!(previous, read_version(&branch, "a"));
        teardown(original, path);
        teardown(branch, branch_path);
    }
}

#[test]
fn validators_reject_foreign_database_collection_and_late_guards() {
    let (mut engine, path) = setup("guard-scope");
    engine
        .deploy(
            b"other",
            "app",
            [1; 32],
            b"v1",
            &cells_manifest(),
            Box::new(cells_runtime()),
        )
        .unwrap();
    for db in [DB, b"other"] {
        engine
            .invoke_mutation(db, "app", "pair", &Value::Null, &default_mutation())
            .unwrap();
    }
    let get = |db: &[u8], name: &str| {
        let row = engine
            .invoke_query(db, "app", name, &s("a"), &CallOptions::default())
            .unwrap();
        EntityVersion(row.as_object().unwrap()["version"].as_str().unwrap().into())
    };
    let correct = get(DB, "edit");
    let wrong = [get(DB, "twin"), get(b"other", "edit")];
    for token in wrong {
        assert_ne!(token, correct);
        let options = MutationOptions {
            expected_entity_version: Some(token),
            ..Default::default()
        };
        assert_eq!(
            engine
                .invoke_mutation(DB, "app", "save", &s("a"), &options)
                .unwrap_err()
                .code,
            "stale_entity"
        );
    }
    let options = MutationOptions {
        expected_entity_version: Some(correct),
        ..Default::default()
    };
    assert_eq!(
        engine
            .invoke_mutation(DB, "app", "late", &s("a"), &options)
            .unwrap_err()
            .code,
        "INVALID_INVOCATION"
    );
    assert_eq!(read_cell(&engine, "premature"), Value::Null);
    assert_eq!(read_cell(&engine, "a-fees"), Value::Null);
    teardown(engine, path);
}

#[test]
fn an_early_patch_check_does_not_weaken_an_explicit_database_guard() {
    let (mut e, path) = setup("global-guard-at-install");
    let ordinary = prepare(&mut e, "put", &put_args("b", 1.0), &default_mutation());
    let guarded = prepare(
        &mut e,
        "put",
        &put_args("a", 2.0),
        &MutationOptions {
            expected_revision: Some(0),
            ..Default::default()
        },
    );
    let first = e.check_patch(&ordinary, 1).unwrap();
    let second = e.check_patch(&guarded, 1).unwrap();
    let w = e.store().begin_write().unwrap();
    e.commit_patch(&w, &first, 1, 0).unwrap().result.unwrap();
    let rejection = e
        .commit_patch(&w, &second, 1, 0)
        .unwrap()
        .result
        .unwrap_err();
    w.commit().unwrap();
    assert_eq!(rejection.code, "stale_revision");
    assert_eq!(read_cell(&e, "a"), Value::Null);
    teardown(e, path);
}
