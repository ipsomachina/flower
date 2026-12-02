//! A composite foreign key's index components must match the exact tuple
//! bytes admitted by the outgoing-reference check.
extern crate alloc;

use flower_engine::{
    engine::{Engine, MutationOptions},
    host::{qualify_collection, qualify_index},
    runtime::NativeRuntime,
    storage::{GroupStore, ScanRange},
};
use flower_sdk::Value;

mod app {
    use flower_sdk::{SqlBudget, SqlWrite, prelude::*};

    #[derive(FlowerType)]
    pub struct Parent {
        group: String,
    }
    #[derive(FlowerType)]
    pub struct Link {
        scope: String,
        point: f64,
    }

    #[collection(name = "parents", key = (String, f64), value = Parent,
        index(name = "by_group", fields(group)))]
    pub struct Parents;
    #[collection(name = "children", key = String, value = Link,
        index(name = "by_parent", fields(scope, point)),
        reference(target = Parents, fields(scope, point), on_delete = cascade))]
    pub struct Children;
    #[collection(name = "blockers", key = String, value = Link,
        index(name = "by_parent", fields(scope, point)),
        reference(target = Parents, fields(scope, point), on_delete = restrict))]
    pub struct Blockers;

    #[collection(name = "members", key = (String, f64, String), value = String,
        reference(target = Parents, key_prefix, on_delete = cascade))]
    pub struct Members;

    #[derive(FlowerType)]
    pub struct ObjectKey {
        amount: f64,
        scope: String,
    }

    #[collection(name = "objects", key = ObjectKey, value = Parent,
        index(name = "by_group", fields(group)))]
    pub struct Objects;
    #[collection(name = "object_members", key = (ObjectKey, String), value = String,
        reference(target = Objects, key_prefix, on_delete = cascade))]
    pub struct ObjectMembers;

    #[mutation]
    pub fn seed_objects(ctx: &mut MutationCtx<'_, '_>, parent: f64, child: f64) -> Result<()> {
        for (scope, group) in [("p", "selected"), ("q", "unrelated")] {
            let key = |amount| ObjectKey {
                amount,
                scope: scope.into(),
            };
            Objects::set(
                ctx,
                &key(parent),
                &Parent {
                    group: group.into(),
                },
            )?;
            ObjectMembers::set(ctx, &(key(child), "tail".into()), &"member".into())?;
        }
        Ok(())
    }

    static DELETE_OBJECTS: SqlWrite<()> = SqlWrite::new(
        "remove_objects",
        "DELETE FROM objects WHERE group = 'selected'",
        SqlBudget::new(1, 8192, 8192),
        1,
    );

    #[mutation]
    pub fn remove_objects(ctx: &mut MutationCtx<'_, '_>) -> Result<u32> {
        DELETE_OBJECTS.run(ctx, &())
    }

    #[mutation]
    pub fn seed_prefix(ctx: &mut MutationCtx<'_, '_>, parent: f64, child: f64) -> Result<()> {
        for (scope, group) in [("p", "selected"), ("q", "unrelated")] {
            Parents::set(
                ctx,
                &(scope.into(), parent),
                &Parent {
                    group: group.into(),
                },
            )?;
            Members::set(ctx, &(scope.into(), child, "tail".into()), &"member".into())?;
        }
        Ok(())
    }

    static DELETE: SqlWrite<()> = SqlWrite::new(
        "remove",
        "DELETE FROM parents WHERE group = 'selected'",
        SqlBudget::new(1, 8192, 8192),
        1,
    );

    #[mutation]
    pub fn seed(ctx: &mut MutationCtx<'_, '_>, restrict: bool) -> Result<()> {
        // The default stored-value decoder moves this float by one ULP on
        // each of two successive round trips.
        let point = -6.07390997770255e-56;
        for (scope, group) in [("p", "selected"), ("q", "unrelated")] {
            Parents::set(
                ctx,
                &(scope.into(), point),
                &Parent {
                    group: group.into(),
                },
            )?;
            let link = Link {
                scope: scope.into(),
                point,
            };
            Children::set(ctx, &scope.into(), &link)?;
            if restrict && scope == "p" {
                Blockers::set(ctx, &scope.into(), &link)?;
            }
        }
        Ok(())
    }

    #[mutation]
    pub fn remove(ctx: &mut MutationCtx<'_, '_>) -> Result<u32> {
        DELETE.run(ctx, &())
    }

    pub static APP: App = App::new(&[
        &Parents,
        &Children,
        &Blockers,
        &Members,
        &Objects,
        &ObjectMembers,
        &SEED_OBJECTS,
        &DELETE_OBJECTS,
        &REMOVE_OBJECTS,
        &SEED_PREFIX,
        &DELETE,
        &SEED,
        &REMOVE,
    ]);
}

fn check_delete(restrict: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = Engine::new(GroupStore::create(dir.path().join("db")).unwrap());
    let rt = NativeRuntime::new(&app::APP);
    engine
        .deploy(
            b"db",
            "app",
            [1; 32],
            b"",
            &rt.manifest().unwrap(),
            Box::new(rt),
        )
        .unwrap();
    let opts = MutationOptions::default();
    let seed = Value::Object([("restrict".into(), Value::Bool(restrict))].into());
    engine
        .invoke_mutation(b"db", "app", "seed", &seed, &opts)
        .unwrap();
    let removed = engine.invoke_mutation(
        b"db",
        "app",
        "remove",
        &Value::Object(Default::default()),
        &opts,
    );
    if restrict {
        assert_eq!(removed.unwrap_err().code, "foreign_key_violation");
    } else {
        assert_eq!(removed.unwrap(), Value::Number(1.0));
    }
    let snapshot = engine.snapshot().unwrap();
    let survivors: &[&str] = if restrict { &["p", "q"] } else { &["q"] };
    let blockers: &[&str] = if restrict { &["p"] } else { &[] };
    for (name, index, arity, scopes) in [
        ("parents", "by_group", 1, survivors),
        ("children", "by_parent", 2, survivors),
        ("blockers", "by_parent", 2, blockers),
    ] {
        let collection = snapshot
            .intern_id(b"db", qualify_collection("app", name).as_bytes())
            .unwrap()
            .unwrap();
        let index = snapshot
            .intern_id(b"db", qualify_index("app", name, index).as_bytes())
            .unwrap()
            .unwrap();
        let keys = snapshot
            .scan_records(b"db", collection, None, None, None, false)
            .unwrap()
            .into_iter()
            .map(|(key, _)| key)
            .collect::<Vec<_>>();
        let mut indexed = snapshot
            .scan_index(b"db", index, arity, &[], ScanRange::default())
            .unwrap()
            .into_iter()
            .map(|(_, key)| key)
            .collect::<Vec<_>>();
        indexed.sort();
        assert_eq!(keys, indexed, "{name}");
        let labels = keys
            .iter()
            .map(|key| {
                let item: serde_json::Value = serde_json::from_slice(key).unwrap();
                item.as_str()
                    .unwrap_or_else(|| item[0].as_str().unwrap())
                    .to_owned()
            })
            .collect::<Vec<_>>();
        assert_eq!(labels, scopes, "{name}");
    }
}

#[test]
fn restrict_finds_the_child_of_the_exact_stored_tuple() {
    check_delete(true);
}

#[test]
fn cascade_finds_the_child_of_the_exact_stored_tuple() {
    check_delete(false);
}

fn surviving_member_keys(seed: &str, remove: &str, members: &str) -> Vec<serde_json::Value> {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = Engine::new(GroupStore::create(dir.path().join("db")).unwrap());
    let rt = NativeRuntime::new(&app::APP);
    engine
        .deploy(
            b"db",
            "app",
            [1; 32],
            b"",
            &rt.manifest().unwrap(),
            Box::new(rt),
        )
        .unwrap();
    let opts = MutationOptions::default();
    let child = Value::Number(-6.07390997770255e-56);
    let parent =
        flower_engine::json::parse_value(&flower_engine::json::render(&child).unwrap()).unwrap();
    let args = Value::Object([("parent".into(), parent), ("child".into(), child)].into());
    engine
        .invoke_mutation(b"db", "app", seed, &args, &opts)
        .unwrap();
    assert_eq!(
        engine
            .invoke_mutation(
                b"db",
                "app",
                remove,
                &Value::Object(Default::default()),
                &opts
            )
            .unwrap(),
        Value::Number(1.0)
    );
    let read = engine.snapshot().unwrap();
    let id = read
        .intern_id(b"db", qualify_collection("app", members).as_bytes())
        .unwrap()
        .unwrap();
    let rows = read
        .scan_records(b"db", id, None, None, None, false)
        .unwrap();
    rows.iter()
        .map(|(key, _)| serde_json::from_slice(key).unwrap())
        .collect()
}

#[test]
fn cascade_finds_numeric_key_prefixes_admitted_by_the_outgoing_check() {
    let keys = surviving_member_keys("seed_prefix", "remove", "members");
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0][0], "q");
}

#[test]
fn cascade_finds_an_object_as_the_first_element_of_a_child_key() {
    // The parent starts with an object. Its tuple children start with an
    // opening bracket and require a second seek under the legacy decoder.
    let keys = surviving_member_keys("seed_objects", "remove_objects", "object_members");
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0][0]["scope"], "q");
}
