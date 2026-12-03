//! Ordinary foreign-key actions, triggers and deletion retention for a
//! successful SQL DELETE, and rollback when the final state is restricted.
extern crate alloc;

mod fixtures;

use fixtures::{n, obj, s};
use flower_engine::{
    engine::{Engine, MutationOptions},
    host::{qualify_collection, qualify_index},
    json::{parse_value, render},
    runtime::NativeRuntime,
    storage::{GroupStore, ScanRange},
};
use flower_sdk::Value;

mod app {
    use flower_sdk::{
        CollectionRef, Ctx, DeletedRow, ReadCtx, Retention, SqlBudget, SqlWrite, Value,
        features::TypedTrigger, prelude::*,
    };

    #[derive(FlowerType)]
    pub struct Parent {
        group: String,
    }
    #[derive(FlowerType)]
    pub struct Child {
        parent: String,
    }
    #[derive(FlowerType)]
    pub struct Link {
        parent: Option<String>,
    }

    #[derive(FlowerType)]
    pub struct ScoredLink {
        parent: Option<String>,
        score: f64,
    }
    #[collection(name = "scored", key = String, value = ScoredLink,
        index(name = "by_parent", fields(parent)),
        index(name = "by_score", fields(score)),
        reference(target = Parents, fields(parent), on_delete = set_null))]
    pub struct ScoredLinks;

    #[mutation]
    pub fn scored_link(ctx: &mut MutationCtx<'_, '_>) -> Result<()> {
        ScoredLinks::set(
            ctx,
            &"link".into(),
            &ScoredLink {
                parent: Some("c".into()),
                score: -6.07390997770255e-56,
            },
        )
    }

    #[mutation]
    pub fn delete_scored_parent(ctx: &mut MutationCtx<'_, '_>, sql: bool) -> Result<()> {
        if sql {
            DELETE.run(
                ctx,
                &Group {
                    group: "outside".into(),
                },
            )?;
        } else {
            Parents::delete(ctx, &"c".into())?;
        }
        Ok(())
    }

    #[collection(name = "parents", key = String, value = Parent, index(name = "by_group", fields(group)))]
    pub struct Parents;
    #[collection(name = "children", key = String, value = Child, index(name = "by_parent", fields(parent), types(String)),
        reference(target = Parents, fields(parent), on_delete = cascade))]
    pub struct Children;
    #[collection(name = "links", key = String, value = Link, index(name = "by_parent", fields(parent)),
        reference(target = Parents, fields(parent), on_delete = set_null))]
    pub struct Links;
    #[collection(name = "blockers", key = String, value = Child, index(name = "by_parent", fields(parent)),
        reference(target = Parents, fields(parent), on_delete = restrict))]
    pub struct Blockers;
    #[collection(name = "audit", key = String, value = Value)]
    pub struct Audit;

    // Archive direct and cascaded deletes under their source collections.
    fn keep(ctx: &mut Ctx<'_, '_>, deletion: &DeletedRow) -> Result<()> {
        let id = String::decode(deletion.key.clone())?;
        if deletion.collection == "children" && id == "restored" {
            return ctx.set(
                CollectionRef::local("children"),
                &deletion.key,
                deletion.value.clone(),
            );
        }
        if deletion.collection == "parents"
            && id == "c"
            && ctx
                .get(CollectionRef::local("audit"), &Value::from("hold"))?
                .is_some()
        {
            return Err(flower_sdk::fail(
                "retention_blocked",
                "archive temporarily held",
            ));
        }
        let key = Value::from(format!("archive/{}/{id}", deletion.collection));
        ctx.set(CollectionRef::local("audit"), &key, deletion.value.clone())
    }
    static KEEP_PARENTS: Retention = Retention {
        name: "keep_parents",
        source: "parents",
        retain: keep,
    };
    static KEEP_CHILDREN: Retention = Retention {
        name: "keep_children",
        source: "children",
        retain: keep,
    };

    struct Detach;
    impl TypedTrigger for Detach {
        type Source = Links;
        const NAME: &'static str = "track_detach";
        fn run(
            ctx: &mut MutationCtx<'_, '_>,
            key: String,
            before: Option<Link>,
            after: Option<Link>,
        ) -> Result<()> {
            if let Some(parent) = before.and_then(|link| link.parent)
                && matches!(after, Some(Link { parent: None }))
            {
                Audit::set(ctx, &format!("detached/{key}"), &Value::from(parent))?;
            }
            Ok(())
        }
    }

    #[derive(FlowerType)]
    struct Group {
        group: String,
    }
    static DELETE: SqlWrite<Group> = SqlWrite::new(
        "remove_group",
        "DELETE FROM parents WHERE group = :group",
        SqlBudget::new(2, 1_000_000, 1_000_000),
        2,
    );

    #[mutation]
    pub fn seed(ctx: &mut MutationCtx<'_, '_>) -> Result<()> {
        for (parent, group) in [("a", "watched"), ("b", "watched"), ("c", "outside")] {
            Parents::set(
                ctx,
                &parent.into(),
                &Parent {
                    group: group.into(),
                },
            )?;
            let child = Child {
                parent: parent.into(),
            };
            for i in 0..3 {
                Children::set(ctx, &format!("{parent}-{i}"), &child)?;
            }
            Links::set(
                ctx,
                &parent.into(),
                &Link {
                    parent: Some(parent.into()),
                },
            )?;
        }
        Blockers::set(ctx, &"block".into(), &Child { parent: "b".into() })
    }

    #[derived]
    pub fn child_count(ctx: &mut DerivedCtx<'_, '_>, parent: String) -> Result<u32> {
        Ok(Children::BY_PARENT
            .prefix((parent,))
            .page(ctx, 10)?
            .rows
            .len() as u32)
    }

    #[query]
    pub fn link_version(
        ctx: &mut QueryCtx<'_, '_>,
        key: String,
    ) -> Result<Option<flower_sdk::EntityVersion>> {
        Ok(Links::get_versioned(ctx, &key)?.map(|row| row.version))
    }

    #[query]
    pub fn visible_count(ctx: &mut QueryCtx<'_, '_>, parent: String) -> Result<u32> {
        let args = ChildCountArgs { parent }.encode()?;
        u32::decode(ctx.get_derived("", CHILD_COUNT.name, &args)?)
    }

    #[mutation]
    pub fn clear(ctx: &mut MutationCtx<'_, '_>, release_blocker: bool) -> Result<u32> {
        let direct = DELETE.run(
            ctx,
            &Group {
                group: "watched".into(),
            },
        )?;
        // A restriction is checked at final commit: the guest gets the count
        // and can still release the reference after staging the set deletion.
        Audit::set(ctx, &"after_statement".into(), &direct.encode()?)?;
        if release_blocker {
            Blockers::delete(ctx, &"block".into())?;
        }
        Ok(direct)
    }
    #[mutation]
    pub fn touch_retained_child(ctx: &mut MutationCtx<'_, '_>, delete_parent: bool) -> Result<()> {
        if delete_parent {
            DELETE.run(
                ctx,
                &Group {
                    group: "outside".into(),
                },
            )?;
        }
        Children::set(ctx, &"restored".into(), &Child { parent: "c".into() })
    }

    fn settle(ctx: &mut MutationCtx<'_, '_>) -> Result<()> {
        ctx.host_op(flower_sdk::HostOp::Settle, Value::Array(Vec::new()))?;
        Ok(())
    }

    #[mutation]
    pub fn revert_after_settle(ctx: &mut MutationCtx<'_, '_>) -> Result<()> {
        settle(ctx)?;
        if Audit::get(ctx, &"keep_nested".into())?.is_some() {
            return Ok(());
        }
        Err(flower_sdk::fail("revert", "undo this nested call"))
    }

    #[mutation]
    pub fn settled_delete(ctx: &mut MutationCtx<'_, '_>, hold: bool) -> Result<bool> {
        if hold {
            Audit::set(ctx, &"hold".into(), &Value::Bool(true))?;
        }
        DELETE.run(
            ctx,
            &Group {
                group: "outside".into(),
            },
        )?;
        if hold {
            // Final settlement must retry the rejected retention hook.
            let error = settle(ctx).unwrap_err();
            assert_eq!(error.code, "retention_blocked");
            return Ok(false);
        }
        let args = Value::Object(Default::default());
        let reverted = ctx.try_mutation("app", "revert_after_settle", &args);
        if matches!(reverted, Ok(flower_sdk::CallOutcome::Success(_))) {
            return Ok(false);
        }
        assert!(
            matches!(reverted, Ok(flower_sdk::CallOutcome::Failure(failure)) if failure.code == "revert")
        );
        let key = "archive/parents/c".into();
        assert!(Audit::get(ctx, &key)?.is_none());
        settle(ctx)?;
        Ok(Audit::get(ctx, &key)?.is_some())
    }

    pub static APP: App = App::new(&[
        &Parents,
        &Children,
        &Links,
        &ScoredLinks,
        &SCORED_LINK,
        &DELETE_SCORED_PARENT,
        &Blockers,
        &Audit,
        &DELETE,
        &SEED,
        &CLEAR,
        &TOUCH_RETAINED_CHILD,
        &REVERT_AFTER_SETTLE,
        &SETTLED_DELETE,
        &CHILD_COUNT,
        &VISIBLE_COUNT,
        &LINK_VERSION,
        &KEEP_PARENTS,
        &KEEP_CHILDREN,
        &Detach::TRIGGER,
    ]);
}

fn row(engine: &Engine, collection: &str, key: &str) -> Option<Value> {
    let read = engine.store().begin_read().unwrap();
    let id = read
        .intern_id(b"db", qualify_collection("app", collection).as_bytes())
        .unwrap()
        .unwrap();
    read.get_record(b"db", id, &render(&s(key)).unwrap())
        .unwrap()
        .map(|bytes| parse_value(&bytes).unwrap())
}

// Inspect physical secondary keys as well as records. A dangling entry could
// otherwise disappear from the result of a normal query's record lookup.
fn indexed(engine: &Engine, collection: &str, index: &str, value: &str) -> Vec<String> {
    let read = engine.store().begin_read().unwrap();
    let id = read
        .intern_id(b"db", qualify_index("app", collection, index).as_bytes())
        .unwrap()
        .unwrap();
    let value = render(&s(value)).unwrap();
    read.scan_index(b"db", id, 1, &[&value], ScanRange::default())
        .unwrap()
        .into_iter()
        .map(|(_, key)| parse_value(&key).unwrap().as_str().unwrap().to_string())
        .collect()
}

fn seeded() -> (tempfile::TempDir, Engine) {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = Engine::new(GroupStore::create(dir.path().join("store")).unwrap());
    let runtime = NativeRuntime::new(&app::APP);
    let manifest = runtime.manifest().unwrap();
    engine
        .deploy(b"db", "app", [61; 32], b"", &manifest, Box::new(runtime))
        .unwrap();
    let options = MutationOptions::default();
    engine
        .invoke_mutation(b"db", "app", "seed", &obj(vec![]), &options)
        .unwrap();
    (dir, engine)
}

#[test]
fn set_null_preserves_unrelated_stored_fields_and_their_index_keys() {
    for sql in [true, false] {
        let (_dir, mut engine) = seeded();
        let opts = MutationOptions::default();
        engine
            .invoke_mutation(b"db", "app", "scored_link", &obj(vec![]), &opts)
            .unwrap();
        let inspect = |engine: &Engine| {
            let read = engine.store().begin_read().unwrap();
            let id = read
                .intern_id(b"db", qualify_collection("app", "scored").as_bytes())
                .unwrap()
                .unwrap();
            let idx = read
                .intern_id(b"db", qualify_index("app", "scored", "by_score").as_bytes())
                .unwrap()
                .unwrap();
            let row = read.get_record(b"db", id, br#""link""#).unwrap().unwrap();
            let fields: std::collections::BTreeMap<String, &serde_json::value::RawValue> =
                serde_json::from_slice(&row).unwrap();
            let entries = read
                .scan_index(b"db", idx, 1, &[], ScanRange::default())
                .unwrap();
            (
                fields["parent"].get().to_owned(),
                fields["score"].get().to_owned(),
                entries,
            )
        };
        let (parent, score, entries) = inspect(&engine);
        assert_eq!(parent, r#""c""#);
        assert_eq!(entries.len(), 1);
        engine
            .invoke_mutation(
                b"db",
                "app",
                "delete_scored_parent",
                &obj(vec![("sql", Value::Bool(sql))]),
                &opts,
            )
            .unwrap();
        assert_eq!(inspect(&engine), ("null".into(), score, entries));
    }
}

#[test]
fn a_cascaded_row_restored_by_retention_rechecks_its_parent() {
    let (_dir, mut engine) = seeded();
    let options = MutationOptions::default();
    let args = |delete_parent| obj(vec![("delete_parent", Value::Bool(delete_parent))]);
    engine
        .invoke_mutation(b"db", "app", "touch_retained_child", &args(false), &options)
        .unwrap();
    // The guest stages the child's original image. The cascade removes it,
    // then retention writes that same image again after the parent is gone.
    let requested = args(true);
    let prepared =
        engine.prepare_mutation(b"db", "app", "touch_retained_child", &requested, &options);
    assert_eq!(prepared.unwrap_err().code, "foreign_key_violation");
    let committed =
        engine.invoke_mutation(b"db", "app", "touch_retained_child", &requested, &options);
    assert_eq!(committed.unwrap_err().code, "foreign_key_violation");
    assert!(row(&engine, "parents", "c").is_some());
    assert_eq!(
        row(&engine, "children", "restored"),
        Some(obj(vec![("parent", s("c"))]))
    );
    assert_eq!(row(&engine, "audit", "archive/parents/c"), None);
}

#[test]
fn aborted_settlement_preserves_pending_deletion_hooks() {
    use flower_engine::engine::PrepareOutcome;

    let (_dir, mut engine) = seeded();
    let options = MutationOptions::default();
    let args = |hold| obj(vec![("hold", Value::Bool(hold))]);
    let prepare = |engine: &mut Engine, hold| {
        engine.prepare_mutation(b"db", "app", "settled_delete", &args(hold), &options)
    };
    let delete = |engine: &mut Engine, hold| {
        engine.invoke_mutation(b"db", "app", "settled_delete", &args(hold), &options)
    };
    assert_eq!(
        prepare(&mut engine, true).unwrap_err().code,
        "retention_blocked"
    );
    let PrepareOutcome::Patch(prepared) = prepare(&mut engine, false).unwrap() else {
        panic!("expected successful nested rollback to prepare");
    };
    assert_eq!(prepared.outcome.unwrap(), Value::Bool(true));
    // A prepared participant must guard the rolled-back call's reads and
    // the original index bucket against concurrent writes.
    use flower_engine::{
        engine::MultiStep,
        storage::{
            SnapshotTable,
            keys::{encode_index_key, encode_record_key},
        },
    };
    let (held, reads) = engine
        .prepare_transaction_multi_locked(
            &[MultiStep {
                db: b"db".to_vec(),
                module: "app".into(),
                method: "settled_delete".into(),
                args: args(false),
            }],
            &options,
        )
        .unwrap();
    let PrepareOutcome::Patch(held) = held else {
        panic!("expected participant patch");
    };
    assert_eq!(held.outcome.unwrap(), Value::Array(vec![Value::Bool(true)]));
    let snapshot = engine.snapshot().unwrap();
    let audit = snapshot
        .intern_id(b"db", qualify_collection("app", "audit").as_bytes())
        .unwrap()
        .unwrap();
    let group = snapshot
        .intern_id(
            b"db",
            qualify_index("app", "parents", "by_group").as_bytes(),
        )
        .unwrap()
        .unwrap();
    for (key, conflict) in [
        (br#""keep_nested""#.as_slice(), true),
        (br#""unrelated""#, false),
    ] {
        let row = encode_record_key(b"db", audit, key).unwrap();
        assert_eq!(reads.touched_by(SnapshotTable::Records, &row), conflict);
    }
    for (value, conflict) in [
        (br#""outside""#.as_slice(), true),
        (br#""unrelated""#, false),
    ] {
        let entry = encode_index_key(b"db", group, &[value], br#""new""#).unwrap();
        assert_eq!(
            reads.touched_by(SnapshotTable::IndexEntries, &entry),
            conflict
        );
    }
    drop(snapshot);
    assert_eq!(
        delete(&mut engine, true).unwrap_err().code,
        "retention_blocked"
    );
    assert!(row(&engine, "parents", "c").is_some());
    assert_eq!(row(&engine, "audit", "hold"), None);
    assert_eq!(delete(&mut engine, false).unwrap(), Value::Bool(true));
    assert!(row(&engine, "parents", "c").is_none());
    assert_eq!(
        row(&engine, "audit", "archive/parents/c"),
        Some(obj(vec![("group", s("outside"))]))
    );
}

#[test]
fn restrict_is_deferred_and_committed_cascades_and_hooks_do_not_inflate_the_count() {
    let (_dir, mut engine) = seeded();
    let options = MutationOptions::default();
    let clear = |engine: &mut Engine, release| {
        engine.invoke_mutation(
            b"db",
            "app",
            "clear",
            &obj(vec![("release_blocker", Value::Bool(release))]),
            &options,
        )
    };

    let view = |engine: &Engine, parent: &str| {
        engine
            .invoke_query(
                b"db",
                "app",
                "visible_count",
                &obj(vec![("parent", s(parent))]),
                &Default::default(),
            )
            .unwrap()
    };
    let version = |engine: &Engine| {
        engine
            .invoke_query(
                b"db",
                "app",
                "link_version",
                &obj(vec![("key", s("a"))]),
                &Default::default(),
            )
            .unwrap()
    };
    let before = version(&engine);
    assert!(matches!(before, Value::String(_)));
    assert_eq!(view(&engine, "a"), n(3.0));
    assert_eq!(view(&engine, "c"), n(3.0));
    assert_eq!(
        clear(&mut engine, false).unwrap_err().code,
        "foreign_key_violation"
    );
    assert_eq!(
        indexed(&engine, "parents", "by_group", "watched"),
        ["a", "b"]
    );
    assert_eq!(indexed(&engine, "blockers", "by_parent", "b"), ["block"]);
    assert_eq!(row(&engine, "audit", "after_statement"), None);
    for id in ["a", "b"] {
        assert_eq!(
            row(&engine, "parents", id),
            Some(obj(vec![("group", s("watched"))]))
        );
        assert_eq!(indexed(&engine, "links", "by_parent", id), [id]);
        assert_eq!(indexed(&engine, "children", "by_parent", id).len(), 3);
        assert_eq!(
            row(&engine, "audit", &format!("archive/parents/{id}")),
            None
        );
        assert_eq!(row(&engine, "audit", &format!("detached/{id}")), None);
    }

    assert_eq!(view(&engine, "a"), n(3.0));
    assert_eq!(
        version(&engine),
        before,
        "the restricted deletion rolled back"
    );
    assert_eq!(clear(&mut engine, true).unwrap(), n(2.0));
    assert_ne!(
        version(&engine),
        before,
        "set-null advanced the dependent row"
    );
    assert_eq!(view(&engine, "a"), n(0.0));
    assert_eq!(view(&engine, "c"), n(3.0));
    assert_eq!(row(&engine, "audit", "after_statement"), Some(n(2.0)));
    assert!(indexed(&engine, "parents", "by_group", "watched").is_empty());
    assert!(indexed(&engine, "blockers", "by_parent", "b").is_empty());
    for id in ["a", "b"] {
        assert_eq!(row(&engine, "parents", id), None);
        assert_eq!(
            row(&engine, "audit", &format!("archive/parents/{id}")),
            Some(obj(vec![("group", s("watched"))]))
        );
        assert_eq!(
            row(&engine, "links", id),
            Some(obj(vec![("parent", Value::Null)]))
        );
        assert!(indexed(&engine, "links", "by_parent", id).is_empty());
        assert_eq!(
            row(&engine, "audit", &format!("detached/{id}")),
            Some(s(id))
        );
        assert!(indexed(&engine, "children", "by_parent", id).is_empty());
        for i in 0..3 {
            let child = format!("{id}-{i}");
            assert_eq!(row(&engine, "children", &child), None);
            assert_eq!(
                row(&engine, "audit", &format!("archive/children/{child}")),
                Some(obj(vec![("parent", s(id))]))
            );
        }
    }
    assert_eq!(indexed(&engine, "parents", "by_group", "outside"), ["c"]);
    assert_eq!(
        indexed(&engine, "children", "by_parent", "c"),
        ["c-0", "c-1", "c-2"]
    );
    assert_eq!(indexed(&engine, "links", "by_parent", "c"), ["c"]);
    assert_eq!(row(&engine, "audit", "detached/c"), None);
    assert_eq!(clear(&mut engine, false).unwrap(), n(0.0));
}

#[test]
fn replicated_effect_limit_includes_indirect_deletes_index_changes_and_archives() {
    use flower_engine::{
        engine::{CallOptions, PrepareOutcome},
        patch,
    };

    // The limit is process-wide. Set it in an isolated copy of this test.
    const CHILD: &str = "FLOWER_TEST_SQL_DELETE_EFFECT_LIMIT";
    if std::env::var_os(CHILD).is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "replicated_effect_limit_includes_indirect_deletes_index_changes_and_archives",
            ])
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }

    let (_dir, mut engine) = seeded();
    let args = obj(vec![("release_blocker", Value::Bool(true))]);
    let opts = MutationOptions {
        call: CallOptions {
            timestamp_ms: Some(5_000),
            ..Default::default()
        },
        ..Default::default()
    };
    let prepare =
        |engine: &mut Engine| engine.prepare_mutation(b"db", "app", "clear", &args, &opts);
    let PrepareOutcome::Patch(first) = prepare(&mut engine).unwrap() else {
        panic!("expected prepared DELETE")
    };
    assert_eq!(first.outcome.unwrap(), n(2.0));
    let decoded = patch::decode_patch(&first.patch).unwrap();
    let read = engine.store().begin_read().unwrap();
    let id = |collection: &str| {
        read.intern_id(b"db", qualify_collection("app", collection).as_bytes())
            .unwrap()
            .unwrap()
    };
    let archives = id("audit");
    let children = id("children");
    let child_index = read
        .intern_id(
            b"db",
            qualify_index("app", "children", "by_parent").as_bytes(),
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        decoded
            .records
            .iter()
            .filter(|r| r.collection == children && r.value.is_none())
            .count(),
        6
    );
    assert_eq!(
        decoded
            .indexes
            .iter()
            .filter(|i| i.index == child_index && !i.present)
            .count(),
        6
    );
    assert!(decoded.records.iter().any(|r| r.collection == archives
        && r.key == br#""archive/children/a-0""#
        && r.value.is_some()));
    drop(read);
    let encoded_bytes = first.patch.len();
    patch::set_max_transaction_bytes(encoded_bytes);
    let PrepareOutcome::Patch(exact) = prepare(&mut engine).unwrap() else {
        panic!("exact bound rejected")
    };
    assert_eq!(exact.patch, first.patch);
    patch::set_max_transaction_bytes(encoded_bytes - 1);
    assert_eq!(
        prepare(&mut engine).unwrap_err().code,
        patch::TRANSACTION_TOO_LARGE
    );
    assert_eq!(
        indexed(&engine, "parents", "by_group", "watched"),
        ["a", "b"]
    );
    assert_eq!(
        indexed(&engine, "children", "by_parent", "a"),
        ["a-0", "a-1", "a-2"]
    );
    assert_eq!(
        row(&engine, "children", "a-0"),
        Some(obj(vec![("parent", s("a"))]))
    );
    assert_eq!(row(&engine, "audit", "archive/children/a-0"), None);
    assert_eq!(row(&engine, "audit", "archive/parents/a"), None);
    assert_eq!(row(&engine, "audit", "detached/a"), None);
}
