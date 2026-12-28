//! Replication-core integration tests: patch prepare/apply, expected
//! revisions, snapshots, the intent log and intent preview, driven
//! through [`Engine`] with in-process closure runtimes.

#[path = "replication/entity.rs"]
mod entity;
mod fixtures;

use fixtures::{
    Guest, arr, field, hc, index, json_schema, k, n, num_schema, obj, object_schema, s, str_schema,
};

use flower_engine::engine::{
    ApplyOutcome, CallOptions, Engine, MultiStep, MutationOptions, PrepareOutcome, RetryIdentity,
};
use flower_engine::intent::IntentStatus;
use flower_engine::preview::default_preview_options;
use flower_engine::retry::ScopedIdentity;
use flower_engine::runtime::{CallKind, ClosureRuntime, HostCall};
use flower_engine::snapshot;
use flower_engine::storage::GroupStore;
use flower_engine::storage::meta;
use flower_sdk::abi::HostOp;
use flower_sdk::{Failure, Value, fail};

fn cells_manifest() -> Value {
    let collection = |name| {
        obj(vec![
            ("name", s(name)),
            ("key", str_schema()),
            (
                "value",
                object_schema(vec![field("v", num_schema(), false)]),
            ),
            ("indexes", arr(vec![index("by_v", vec!["v"])])),
            ("references", arr(vec![])),
        ])
    };
    obj(vec![
        (
            "collections",
            arr(vec![collection("cells"), collection("twins")]),
        ),
        (
            "definitions",
            arr(vec![
                definition("put", "mutation"),
                definition("fail", "mutation"),
                definition("echo", "mutation"),
                definition("fail_with_details", "mutation"),
                definition("get", "query"),
                definition("edit", "query"),
                definition("edit_fallback", "query"),
                definition("save", "mutation"),
                definition("wrong", "mutation"),
                definition("recreate", "mutation"),
                definition("noop", "mutation"),
                definition("counterfeit", "mutation"),
                definition("nested_save", "mutation"),
                definition("outer_save", "mutation"),
                definition("rollback_fee", "mutation"),
                definition("late", "mutation"),
                definition("pair", "mutation"),
                definition("twin", "query"),
            ]),
        ),
        ("triggers", arr(vec![])),
        ("http", arr(vec![])),
    ])
}

fn definition(name: &str, kind: &str) -> Value {
    obj(vec![
        ("name", s(name)),
        ("kind", s(kind)),
        ("args", json_schema()),
    ])
}

fn setup(test: &str) -> (Engine, std::path::PathBuf) {
    let mut path = std::env::temp_dir();
    path.push(format!("flower-replication-{test}-{}", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let store = GroupStore::create(&path).unwrap();
    let mut engine = Engine::new(store);
    engine
        .deploy(
            b"db",
            "app",
            [1u8; 32],
            b"v1",
            &cells_manifest(),
            Box::new(cells_runtime()),
        )
        .unwrap();
    (engine, path)
}

fn teardown(engine: Engine, path: std::path::PathBuf) {
    drop(engine);
    let _ = std::fs::remove_file(&path);
}

fn set(host: &mut dyn HostCall, collection: &str, key: &str, value: Value) -> Result<(), Failure> {
    hc(
        host,
        HostOp::Set,
        vec![s(""), s(collection), s(&k(key)), value],
    )?;
    Ok(())
}

fn get(host: &mut dyn HostCall, collection: &str, key: &str) -> Result<Value, Failure> {
    hc(host, HostOp::Get, vec![s(""), s(collection), s(&k(key))])
}

fn cells_runtime() -> ClosureRuntime<impl Guest> {
    ClosureRuntime::new(
        |kind: CallKind, _module: &str, name: &str, args: &Value, host: &mut dyn HostCall| match (
            kind, name,
        ) {
            (CallKind::Mutation, "put") => {
                let Value::Object(map) = args else {
                    return Err(fail("TYPE_MISMATCH", "put takes an object"));
                };
                let key = match map.get("key") {
                    Some(Value::String(key)) => key.clone(),
                    _ => return Err(fail("TYPE_MISMATCH", "put key is not a string")),
                };
                let value = match map.get("v") {
                    Some(Value::Number(_)) => map.get("v").unwrap().clone(),
                    _ => return Err(fail("TYPE_MISMATCH", "put v is not a number")),
                };
                set(host, "cells", &key, obj(vec![("v", value)]))?;
                Ok(s("put-ok"))
            }
            (CallKind::Mutation, "late") => {
                set(host, "cells", "premature", obj(vec![("v", n(99.0))]))?;
                let _ = hc(
                    host,
                    HostOp::RequireEntityVersion,
                    vec![s(""), s("cells"), args.clone()],
                );
                Ok(Value::Null)
            }
            (CallKind::Mutation, "pair") => {
                for name in ["cells", "twins"] {
                    set(host, name, "a", obj(vec![("v", n(1.0))]))?;
                }
                Ok(Value::Null)
            }
            (CallKind::Query, "twin") => hc(
                host,
                HostOp::GetVersioned,
                vec![s(""), s("twins"), args.clone()],
            ),
            (CallKind::Query, "edit_fallback") => match hc(
                host,
                HostOp::GetVersioned,
                vec![s(""), s("cells"), args.clone()],
            ) {
                Err(failure) if failure.code == "entity_versions_inactive" => Ok(Value::Null),
                other => other,
            },
            (CallKind::Query, "edit") => hc(
                host,
                HostOp::GetVersioned,
                vec![s(""), s("cells"), args.clone()],
            ),
            (CallKind::Mutation, "save" | "wrong") => {
                hc(
                    host,
                    HostOp::RequireEntityVersion,
                    vec![s(""), s("cells"), args.clone()],
                )?;
                let Value::String(key) = args else {
                    unreachable!()
                };
                set(
                    host,
                    "cells",
                    if name == "wrong" { "neighbor" } else { key },
                    obj(vec![("v", n(2.0))]),
                )?;
                let account = format!("{key}-fees");
                let charged = match get(host, "cells", &account)? {
                    Value::Object(previous) => match previous.get("v") {
                        Some(Value::Number(amount)) => *amount,
                        _ => 0.0,
                    },
                    _ => 0.0,
                };
                set(host, "cells", &account, obj(vec![("v", n(charged + 10.0))]))?;
                Ok(s("saved"))
            }
            (CallKind::Mutation, "nested_save" | "outer_save") => {
                let inner = if name == "nested_save" {
                    "save"
                } else {
                    hc(
                        host,
                        HostOp::RequireEntityVersion,
                        vec![s(""), s("cells"), args.clone()],
                    )?;
                    "rollback_fee"
                };
                // Deliberately catch the inner result to exercise the savepoint.
                let _ = hc(
                    host,
                    HostOp::Call,
                    vec![s(""), s(inner), args.clone(), Value::Bool(true)],
                );
                let key = args.as_str().unwrap();
                set(host, "cells", key, obj(vec![("v", n(3.0))]))?;
                set(
                    host,
                    "cells",
                    &format!("{key}-fees"),
                    obj(vec![("v", n(10.0))]),
                )?;
                Ok(s("saved"))
            }
            (CallKind::Mutation, "rollback_fee") => {
                set(host, "cells", "inner-fees", obj(vec![("v", n(20.0))]))?;
                Err(fail("insufficient_funds", "the inner transfer failed"))
            }
            (CallKind::Mutation, "recreate") => {
                hc(
                    host,
                    HostOp::Delete,
                    vec![s(""), s("cells"), s(&args.canonical_json().unwrap())],
                )?;
                let Value::String(key) = args else {
                    unreachable!()
                };
                set(host, "cells", key, obj(vec![("v", n(1.0))]))?;
                Ok(Value::Null)
            }
            (CallKind::Mutation, "noop") => Ok(Value::Null),
            (CallKind::Mutation, "counterfeit") => {
                hc(
                    host,
                    HostOp::RequireEntityVersion,
                    vec![s(""), s("cells"), args.clone()],
                )?;
                Err(fail(
                    "stale_entity",
                    "a business error without a comparison",
                ))
            }
            (CallKind::Mutation, "fail") => Err(fail("BOOM", "it broke")),
            (CallKind::Mutation, "echo") => Ok(args.clone()),
            (CallKind::Mutation, "fail_with_details") => {
                Err(flower_sdk::fail_with("BOOM", "it broke", args.clone()))
            }
            (CallKind::Query, "get") => {
                let Value::Object(map) = args else {
                    return Err(fail("TYPE_MISMATCH", "get takes an object"));
                };
                let key = match map.get("key") {
                    Some(Value::String(key)) => key.clone(),
                    _ => return Err(fail("TYPE_MISMATCH", "get key is not a string")),
                };
                let value = get(host, "cells", &key)?;
                match value {
                    Value::Null => Ok(Value::Null),
                    Value::Object(map) => Ok(map.get("v").cloned().unwrap_or(Value::Null)),
                    _ => Ok(value),
                }
            }
            _ => Err(fail("UNKNOWN_METHOD", name.to_string())),
        },
    )
}

fn default_mutation() -> MutationOptions {
    MutationOptions::default()
}

fn retry_options(intent: &[u8], fingerprint: u8) -> MutationOptions {
    let mut fp = [0u8; 32];
    fp[0] = fingerprint;
    MutationOptions {
        retry: Some(RetryIdentity {
            identity: ScopedIdentity {
                incarnation: 0,
                epoch: 0,
                intent: intent.to_vec(),
            },
            fingerprint: fp,
        }),
        ..Default::default()
    }
}

fn put_args(key: &str, v: f64) -> Value {
    obj(vec![("key", s(key)), ("v", n(v))])
}

fn get_args(key: &str) -> Value {
    obj(vec![("key", s(key))])
}

fn revision(engine: &Engine, db: &[u8]) -> u64 {
    let read = engine.store().begin_read().unwrap();
    read.meta_u64(db, meta::REVISION).unwrap()
}

fn applied(engine: &Engine, db: &[u8]) -> u64 {
    let read = engine.store().begin_read().unwrap();
    read.meta_u64(db, meta::APPLIED_LOG).unwrap()
}

fn read_cell(engine: &Engine, key: &str) -> Value {
    engine
        .invoke_query(b"db", "app", "get", &get_args(key), &CallOptions::default())
        .unwrap()
}

fn unwrap_patch(outcome: PrepareOutcome) -> flower_engine::lane::PreparedPatch {
    match outcome {
        PrepareOutcome::Patch(prepared) => prepared,
        _ => panic!("prepare short-circuited"),
    }
}

#[test]
fn replicated_results_and_receipts_preserve_literal_field_names() {
    let (mut engine, path) = setup("literal-result");
    let marker = "$serde_json::private::RawValue";
    let args = arr(vec![
        obj(vec![(marker, n(42.0))]),
        obj(vec![(marker, s("null"))]),
    ]);
    for (position, method, expected) in [
        (1, "echo", Ok(args.clone())),
        (
            2,
            "fail_with_details",
            Err(flower_sdk::fail_with("BOOM", "it broke", args.clone())),
        ),
    ] {
        let options = retry_options(method.as_bytes(), 3);
        let prepare = |engine: &mut Engine| {
            engine
                .prepare_mutation(b"db", "app", method, &args, &options)
                .unwrap()
        };
        let patch = unwrap_patch(prepare(&mut engine));
        assert_eq!(
            engine.apply_patch(&patch.patch, position).unwrap().result,
            expected
        );
        let PrepareOutcome::Replayed(result, _) = prepare(&mut engine) else {
            panic!("expected receipt replay");
        };
        assert_eq!(result, expected);
    }
    let steps = [MultiStep {
        db: b"db".to_vec(),
        module: "app".into(),
        method: "echo".into(),
        args: args.clone(),
    }];
    let prepared = unwrap_patch(
        engine
            .prepare_transaction_multi(&steps, &default_mutation())
            .unwrap(),
    );
    assert_eq!(
        engine
            .apply_multi_patch(&prepared.patch, 3)
            .unwrap()
            .results,
        vec![Ok(args)]
    );
    teardown(engine, path);
}

#[test]
fn prepare_apply_round_trip() {
    let (mut engine, path) = setup("roundtrip");
    // Prepare commits nothing: the row is invisible until apply.
    let prepared = unwrap_patch(
        engine
            .prepare_mutation(
                b"db",
                "app",
                "put",
                &put_args("t1", 1.0),
                &default_mutation(),
            )
            .unwrap(),
    );
    assert_eq!(prepared.outcome.unwrap(), s("put-ok"));
    assert_eq!(read_cell(&engine, "t1"), Value::Null);
    assert_eq!(revision(&engine, b"db"), 0);
    let ApplyOutcome {
        result, revision, ..
    } = engine.apply_patch(&prepared.patch, 1).unwrap();
    assert_eq!(result.unwrap(), s("put-ok"));
    assert_eq!(revision, 1);
    assert_eq!(read_cell(&engine, "t1"), n(1.0));
    assert_eq!(applied(&engine, b"db"), 1);
    // A second patch applies at the next position with the next revision.
    let prepared = unwrap_patch(
        engine
            .prepare_mutation(
                b"db",
                "app",
                "put",
                &put_args("t2", 2.0),
                &default_mutation(),
            )
            .unwrap(),
    );
    let ApplyOutcome {
        result, revision, ..
    } = engine.apply_patch(&prepared.patch, 2).unwrap();
    assert!(result.is_ok());
    assert_eq!(revision, 2);
    assert_eq!(read_cell(&engine, "t2"), n(2.0));
    teardown(engine, path);
}

#[test]
fn prepare_failure_replicates_receipt() {
    let (mut engine, path) = setup("failpatch");
    let options = retry_options(b"intent-1", 7);
    let prepared = unwrap_patch(
        engine
            .prepare_mutation(b"db", "app", "fail", &Value::Null, &options)
            .unwrap(),
    );
    let failure = prepared.outcome.unwrap_err();
    assert_eq!(failure.code, "BOOM");
    // Failure patches persist only their receipt, without a revision bump.
    let ApplyOutcome {
        result,
        revision,
        receipt_recorded,
        ..
    } = engine.apply_patch(&prepared.patch, 1).unwrap();
    assert!(receipt_recorded);
    assert_eq!(result.unwrap_err().code, "BOOM");
    assert_eq!(revision, 0);
    assert_eq!(applied(&engine, b"db"), 1);
    // Retries replay the failure instead of re-executing: no patch.
    let replay = engine
        .prepare_mutation(b"db", "app", "fail", &Value::Null, &options)
        .unwrap();
    let PrepareOutcome::Replayed(Err(failure), committed) = replay else {
        panic!("expected the original committed refusal, got {replay:?}");
    };
    assert_eq!(failure.code, "BOOM");
    assert_eq!(
        committed,
        Some(flower_engine::retry::Committed {
            revision: 0,
            position: 1
        })
    );
    // Success receipts replay as values without proposing either.
    let options = retry_options(b"intent-2", 9);
    let prepared = unwrap_patch(
        engine
            .prepare_mutation(b"db", "app", "put", &put_args("t9", 9.0), &options)
            .unwrap(),
    );
    engine.apply_patch(&prepared.patch, 2).unwrap();
    let replay = engine
        .prepare_mutation(b"db", "app", "put", &put_args("t9", 9.0), &options)
        .unwrap();
    // The replay names where the original committed: the revision it
    // left and its log position.
    match replay {
        PrepareOutcome::Replayed(Ok(value), committed) => {
            assert_eq!(value, s("put-ok"));
            assert_eq!(
                committed,
                Some(flower_engine::retry::Committed {
                    revision: 1,
                    position: 2,
                })
            );
        }
        _ => panic!("retry did not replay"),
    }
    teardown(engine, path);
}

#[test]
fn expected_revision_rejects_locally() {
    let (mut engine, path) = setup("expected-local");
    let mut options = default_mutation();
    options.expected_revision = Some(0);
    engine
        .invoke_mutation(b"db", "app", "put", &put_args("t1", 1.0), &options)
        .unwrap();
    assert_eq!(revision(&engine, b"db"), 1);
    // The database moved: the same expectation now rejects.
    let failure = engine
        .invoke_mutation(b"db", "app", "put", &put_args("t2", 2.0), &options)
        .unwrap_err();
    assert_eq!(failure.code, "stale_revision");
    assert_eq!(read_cell(&engine, "t2"), Value::Null);
    teardown(engine, path);
}

#[test]
fn expected_revision_rejects_at_apply() {
    let (mut engine, path) = setup("expected-apply");
    let mut options = default_mutation();
    options.expected_revision = Some(0);
    let first = unwrap_patch(
        engine
            .prepare_mutation(b"db", "app", "put", &put_args("t1", 1.0), &options)
            .unwrap(),
    );
    let second = unwrap_patch(
        engine
            .prepare_mutation(b"db", "app", "put", &put_args("t2", 2.0), &options)
            .unwrap(),
    );
    engine.apply_patch(&first.patch, 1).unwrap();
    // Both prepares expected revision 0; only the first applies.
    let ApplyOutcome {
        result, revision, ..
    } = engine.apply_patch(&second.patch, 2).unwrap();
    assert_eq!(result.unwrap_err().code, "stale_revision");
    assert_eq!(revision, 1);
    assert_eq!(applied(&engine, b"db"), 2);
    assert_eq!(read_cell(&engine, "t2"), Value::Null);
    teardown(engine, path);
}

#[test]
fn version_mismatch_rejects_apply() {
    let (mut engine, path) = setup("versions");
    let prepared = unwrap_patch(
        engine
            .prepare_mutation(
                b"db",
                "app",
                "put",
                &put_args("t1", 1.0),
                &default_mutation(),
            )
            .unwrap(),
    );
    // Deploying a new bundle retires the patch's versions: every applier
    // rejects deterministically as stale (the submitter re-prepares)
    // instead of installing effects under the wrong code or halting.
    engine
        .deploy(
            b"db",
            "app",
            [2u8; 32],
            b"v2",
            &cells_manifest(),
            Box::new(cells_runtime()),
        )
        .unwrap();
    let ApplyOutcome {
        result, revision, ..
    } = engine.apply_patch(&prepared.patch, 1).unwrap();
    assert_eq!(result.unwrap_err().code, "stale_revision");
    assert_eq!(revision, 0);
    assert_eq!(applied(&engine, b"db"), 1);
    assert_eq!(read_cell(&engine, "t1"), Value::Null);
    teardown(engine, path);
}

#[test]
fn position_must_advance() {
    let (mut engine, path) = setup("position");
    let first = unwrap_patch(
        engine
            .prepare_mutation(
                b"db",
                "app",
                "put",
                &put_args("t1", 1.0),
                &default_mutation(),
            )
            .unwrap(),
    );
    engine.apply_patch(&first.patch, 1).unwrap();
    let second = unwrap_patch(
        engine
            .prepare_mutation(
                b"db",
                "app",
                "put",
                &put_args("t2", 2.0),
                &default_mutation(),
            )
            .unwrap(),
    );
    let failure = engine.apply_patch(&second.patch, 1).unwrap_err();
    assert!(failure.message.contains("does not advance"), "{failure:?}");
    engine.apply_patch(&second.patch, 2).unwrap();
    assert_eq!(read_cell(&engine, "t2"), n(2.0));
    teardown(engine, path);
}

#[test]
fn intent_lifecycle() {
    let (mut engine, path) = setup("intents");
    let both = engine
        .enqueue_command_intent(
            b"db",
            "app",
            "put",
            &arr(vec![]),
            b"both",
            Some(1),
            Some(&flower_protocol::EntityVersion(format!(
                "e1.{}",
                "00".repeat(32)
            ))),
            10,
        )
        .unwrap_err();
    assert_eq!(both.code, "incompatible_preconditions");
    assert!(engine.get_intent(b"both").unwrap().is_none());
    let args = put_args("t1", 1.0);
    let first = engine
        .enqueue_intent(b"db", "app/put", &args, b"id-1", &[7u8; 32], Some(3), 10)
        .unwrap();
    let second = engine
        .enqueue_intent(b"db", "app/put", &args, b"id-2", &[8u8; 32], None, 10)
        .unwrap();
    assert_eq!((first, second), (1, 2));
    // Duplicate identities return the existing sequence.
    let again = engine
        .enqueue_intent(b"db", "app/put", &args, b"id-1", &[7u8; 32], Some(3), 10)
        .unwrap();
    assert_eq!(again, 1);
    let intent = engine.get_intent(b"id-1").unwrap().unwrap();
    assert_eq!(intent.sequence, 1);
    assert_eq!(intent.db, b"db");
    assert_eq!(intent.expected_revision, Some(3));
    assert_eq!(intent.status, IntentStatus::Queued);
    let listed = engine.list_intents(Some(b"db")).unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].sequence, 1);
    // The lifecycle walks forward and rejects illegal jumps.
    engine
        .mark_intent(b"id-1", IntentStatus::Submitted)
        .unwrap();
    assert!(
        engine
            .mark_intent(b"id-1", IntentStatus::Committed { revision: 9 })
            .is_err()
    );
    engine
        .mark_intent(b"id-1", IntentStatus::Acknowledged)
        .unwrap();
    engine
        .mark_intent(b"id-1", IntentStatus::Committed { revision: 9 })
        .unwrap();
    assert!(engine.mark_intent(b"id-1", IntentStatus::Queued).is_err());
    assert!(engine.drop_intent(b"id-1").unwrap());
    assert!(!engine.drop_intent(b"id-1").unwrap());
    assert!(engine.get_intent(b"id-1").unwrap().is_none());
    assert!(
        engine
            .mark_intent(b"missing", IntentStatus::Submitted)
            .is_err()
    );
    // The bound counts live intents: one remains, so a bound of one is full.
    let failure = engine
        .enqueue_intent(b"db", "app/put", &args, b"id-3", &[9u8; 32], None, 1)
        .unwrap_err();
    assert_eq!(failure.code, "intent_queue_full");
    assert!(engine.drop_intent(b"id-2").unwrap());
    teardown(engine, path);
}

#[test]
fn preview_reads_own_intents() {
    let (mut engine, path) = setup("preview");
    engine
        .invoke_mutation(
            b"db",
            "app",
            "put",
            &put_args("t1", 1.0),
            &default_mutation(),
        )
        .unwrap();
    engine
        .enqueue_intent(
            b"db",
            "app/put",
            &put_args("t2", 2.0),
            b"id-1",
            &[7u8; 32],
            None,
            10,
        )
        .unwrap();
    // The failing intent ends the prefix: the intent after it never previews.
    engine
        .enqueue_intent(
            b"db",
            "app/fail",
            &Value::Null,
            b"id-2",
            &[8u8; 32],
            None,
            10,
        )
        .unwrap();
    engine
        .enqueue_intent(
            b"db",
            "app/put",
            &put_args("t3", 3.0),
            b"id-3",
            &[9u8; 32],
            None,
            10,
        )
        .unwrap();
    let options = default_preview_options();
    let preview = engine.preview(b"db", &options).unwrap();
    assert_eq!(preview.previewed, vec![b"id-1".to_vec()]);
    // Preview-mode reads see the snapshot plus the overlay.
    let out = engine
        .invoke_query_preview(
            b"db",
            "app",
            "get",
            &get_args("t2"),
            &preview.overlay,
            &CallOptions::default(),
        )
        .unwrap();
    assert_eq!(out, n(2.0));
    let out = engine
        .invoke_query_preview(
            b"db",
            "app",
            "get",
            &get_args("t3"),
            &preview.overlay,
            &CallOptions::default(),
        )
        .unwrap();
    assert_eq!(out, Value::Null);
    // The committed snapshot is untouched by the preview.
    assert_eq!(read_cell(&engine, "t2"), Value::Null);
    teardown(engine, path);
}

#[test]
fn preview_resolves_the_full_module_name() {
    let (mut engine, path) = setup("preview-module");
    engine
        .deploy(
            b"db",
            "team/app",
            [2u8; 32],
            b"v2",
            &cells_manifest(),
            Box::new(cells_runtime()),
        )
        .unwrap();
    engine
        .enqueue_intent(
            b"db",
            &flower_engine::intent::method_alias("team/app", "put"),
            &put_args("t1", 1.0),
            b"id-1",
            &[7u8; 32],
            None,
            10,
        )
        .unwrap();
    let preview = engine.preview(b"db", &default_preview_options()).unwrap();
    assert_eq!(preview.previewed, vec![b"id-1".to_vec()]);
    teardown(engine, path);
}

#[test]
fn preview_bound_ends_prefix() {
    let (mut engine, path) = setup("preview-bound");
    engine
        .enqueue_intent(
            b"db",
            "app/put",
            &put_args("t1", 1.0),
            b"id-1",
            &[7u8; 32],
            None,
            10,
        )
        .unwrap();
    let mut options = default_preview_options();
    options.max_journal_ops = 0;
    // A zero-operation overlay fits nothing: the prefix is empty.
    let preview = engine.preview(b"db", &options).unwrap();
    assert!(preview.previewed.is_empty());
    teardown(engine, path);
}

#[test]
fn snapshot_serves_after_install() {
    let (mut engine, path) = setup("snap-serve");
    engine
        .invoke_mutation(
            b"db",
            "app",
            "put",
            &put_args("t1", 1.0),
            &default_mutation(),
        )
        .unwrap();
    let (meta, payload) = snapshot::encode_snapshot(engine.store(), b"db").unwrap();
    let file = snapshot::encode_snapshot_file(&meta, &payload).unwrap();
    drop(engine);
    let _ = std::fs::remove_file(&path);
    let mut other = std::env::temp_dir();
    other.push(format!(
        "flower-replication-snap-copy-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&other);
    let store = GroupStore::create(&other).unwrap();
    let (meta, payload) = snapshot::decode_snapshot_file(&file).unwrap();
    snapshot::apply_snapshot(&store, &meta, &payload).unwrap();
    let mut engine = Engine::new(store);
    engine
        .reload_module(b"db", "app", Box::new(cells_runtime()))
        .unwrap();
    assert_eq!(read_cell(&engine, "t1"), n(1.0));
    // The install carries the applied position, so the next patch
    // continues the sequence instead of restarting it.
    let prepared = unwrap_patch(
        engine
            .prepare_mutation(
                b"db",
                "app",
                "put",
                &put_args("t2", 2.0),
                &default_mutation(),
            )
            .unwrap(),
    );
    let next = applied(&engine, b"db") + 1;
    engine.apply_patch(&prepared.patch, next).unwrap();
    assert_eq!(read_cell(&engine, "t2"), n(2.0));
    teardown(engine, other);
}

#[test]
fn scoped_receipts_bind_subject_and_tenant_through_admission_and_apply() {
    let (mut engine, path) = setup("scoped-owner");
    let options = |subject: &str, tenant: &str, token: &str| {
        let mut options = retry_options(&[17; 32], 11);
        options.call.principal = Some(
            flower_sdk::Principal::new(subject.into(), Some(tenant.into()), Some(s(token)))
                .unwrap(),
        );
        options.call.credentials = Some(s(token));
        options
    };
    let args = put_args("parcel", 1.0);
    let alice = options("driver-a", "one", "first");
    let karim = options("driver-b", "one", "other");
    let prepare = |engine: &mut Engine, options: &MutationOptions| {
        engine
            .prepare_mutation(b"db", "app", "put", &args, options)
            .unwrap()
    };
    // Two proposals can miss the same receipt before either has committed.
    let first = unwrap_patch(prepare(&mut engine, &alice));
    let competing = unwrap_patch(prepare(&mut engine, &karim));
    let original = engine.apply_patch(&first.patch, 1).unwrap();
    assert!(original.result.is_ok());
    let refused = engine.apply_patch(&competing.patch, 2).unwrap();
    assert_eq!(refused.result.unwrap_err().code, "identity_conflict");
    assert!(!refused.duplicate);
    assert_eq!(refused.revision, original.revision);
    for other in [&karim, &options("driver-a", "two", "other-tenant")] {
        assert!(
            matches!(prepare(&mut engine, other), PrepareOutcome::Done(Err(f)) if f.code == "identity_conflict")
        );
    }
    assert!(matches!(
        prepare(&mut engine, &options("driver-a", "one", "renewed")),
        PrepareOutcome::Replayed(Ok(_), Some(committed)) if committed.position == 1
    ));
    teardown(engine, path);
}

#[test]
fn legacy_content_only_f1_receipts_require_business_proof() {
    let (mut engine, path) = setup("legacy-scoped-owner");
    let options = retry_options(&[18; 32], 12);
    let args = put_args("parcel", 1.0);
    let first = unwrap_patch(
        engine
            .prepare_mutation(b"db", "app", "put", &args, &options)
            .unwrap(),
    );
    // A committed log position proves where the receipt was stored, not who owns it.
    let mut patch = flower_engine::patch::decode_patch(&first.patch).unwrap();
    let stored = &mut patch.receipts[0].1;
    let mut receipt = flower_engine::retry::Receipt::decode(stored).unwrap();
    receipt.fingerprint = options.retry.as_ref().unwrap().fingerprint;
    *stored = receipt.encode().unwrap();
    let original = engine
        .apply_patch(&flower_engine::patch::encode_patch(&patch).unwrap(), 1)
        .unwrap();
    assert!(original.result.is_ok());
    assert!(matches!(
        engine.prepare_mutation(b"db", "app", "put", &args, &options).unwrap(),
        PrepareOutcome::Done(Err(failure)) if failure.code == "outcome_unavailable"
    ));
    assert_eq!(applied(&engine, b"db"), 1);
    teardown(engine, path);
}

#[test]
fn unscoped_cache_only_replays_the_outcome_in_the_current_receipt() {
    let (mut engine, path) = setup("unscoped-cache");
    let key = b"parcel";
    let options = |subject: &str| MutationOptions {
        idempotency_key: Some(key.to_vec()),
        call: CallOptions {
            principal: Some(flower_sdk::Principal::new(subject.into(), None, None).unwrap()),
            ..Default::default()
        },
        ..Default::default()
    };
    let alice = options("alice");
    let karim = options("karim");
    let args = put_args("parcel", 1.0);
    let prepare = |engine: &mut Engine, name: &str, options: &MutationOptions| {
        engine
            .prepare_mutation(b"db", "app", name, &args, options)
            .unwrap()
    };

    let first = unwrap_patch(prepare(&mut engine, "put", &alice));
    let competing = unwrap_patch(prepare(&mut engine, "fail", &karim));
    let committed = engine.apply_patch(&first.patch, 1).unwrap();
    let losing = engine.apply_patch(&competing.patch, 2).unwrap();
    assert_eq!(
        losing.result.as_ref().unwrap_err().code,
        "identity_conflict"
    );

    // The cluster delivers cache callbacks after apply. The second caller's
    // refusal wrote no receipt of its own.
    engine.cache_idempotency(b"db", key, &committed.result, u64::MAX);
    engine.cache_idempotency(b"db", key, &losing.result, u64::MAX);
    assert!(matches!(prepare(&mut engine, "put", &alice),
        PrepareOutcome::Replayed(Ok(value), Some(stamp)) if value == s("put-ok") && stamp.position == 1
    ));
    assert!(matches!(prepare(&mut engine, "put", &karim),
        PrepareOutcome::Done(Err(failure)) if failure.code == "identity_conflict"
    ));

    // Collection in the replicated table does not evict this member's cache.
    let collect = |engine: &Engine| {
        let write = engine.store().begin_write().unwrap();
        assert!(
            write
                .delete_receipt(b"db", &flower_engine::retry::unscoped_identity_key(key))
                .unwrap()
        );
        write.commit().unwrap();
    };
    collect(&engine);
    let next = unwrap_patch(prepare(&mut engine, "fail", &alice));
    assert_eq!(
        engine
            .apply_patch(&next.patch, 3)
            .unwrap()
            .result
            .unwrap_err()
            .code,
        "BOOM"
    );
    // A follower's apply need never populate its local cache. Old memory
    // cannot acquire the replacement's stamp even when the owner is the same.
    assert!(matches!(prepare(&mut engine, "put", &alice),
        PrepareOutcome::Replayed(Err(failure), Some(stamp)) if failure.code == "BOOM" && stamp.position == 3
    ));
    collect(&engine);
    let new_owner = unwrap_patch(prepare(&mut engine, "put", &karim));
    assert!(
        engine
            .apply_patch(&new_owner.patch, 4)
            .unwrap()
            .result
            .is_ok()
    );
    assert!(matches!(prepare(&mut engine, "put", &karim),
        PrepareOutcome::Replayed(Ok(_), Some(stamp)) if stamp.position == 4
    ));
    teardown(engine, path);
}
