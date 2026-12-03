//! Compare fuel accounting for SQL and ordinary Rust deletes across a cascade.
extern crate alloc;

use flower_engine::{
    engine::{Engine, MutationOptions},
    runtime::NativeRuntime,
    storage::GroupStore,
};
use flower_sdk::Value;

mod app {
    use flower_sdk::{SqlBudget, SqlWrite, prelude::*};

    #[derive(FlowerType)]
    pub struct Link {
        pub parent: String,
    }
    #[collection(name = "roots", key = String, value = String)]
    pub struct Roots;
    #[collection(name = "links", key = String, value = Link,
        index(name = "by_parent", fields(parent)),
        reference(target = Roots, fields(parent), on_delete = cascade))]
    pub struct Links;
    #[collection(name = "leaves", key = (String, String), value = String,
        reference(target = Links, key_prefix, on_delete = cascade))]
    pub struct Leaves;

    pub static REMOVE: SqlWrite<()> = SqlWrite::new(
        "remove",
        "DELETE FROM roots WHERE _key = 'r'",
        SqlBudget::scan(1, 8192, 8192),
        1,
    );

    #[mutation]
    pub fn seed(ctx: &mut MutationCtx<'_, '_>, indirect: bool) -> Result<()> {
        Roots::set(ctx, &"r".into(), &"root".into())?;
        Links::set(ctx, &"branch".into(), &Link { parent: "r".into() })?;
        for i in 0..64 {
            let key = format!("{i:02}{}", "x".repeat(8192));
            if indirect {
                Leaves::set(ctx, &("branch".into(), key), &"leaf".into())?;
            } else {
                Links::set(ctx, &key, &Link { parent: "r".into() })?;
            }
        }
        Ok(())
    }

    #[mutation(timeout = "300ms")]
    pub fn bounded(ctx: &mut MutationCtx<'_, '_>) -> Result<u32> {
        REMOVE.run(ctx, &())
    }
    #[mutation]
    pub fn ordinary(ctx: &mut MutationCtx<'_, '_>) -> Result<()> {
        Roots::delete(ctx, &"r".into())
    }
    #[mutation]
    pub fn seed_hook(ctx: &mut MutationCtx<'_, '_>, mode: String) -> Result<()> {
        Roots::set(ctx, &"r".into(), &mode)
    }
    fn remove_restored_root(
        ctx: &mut flower_sdk::Ctx<'_, '_>,
        deletion: &flower_sdk::DeletedRow,
    ) -> Result<()> {
        let roots = flower_sdk::CollectionRef::local("roots");
        match deletion.value.as_str() {
            Some("first removal") => {
                ctx.set(
                    roots,
                    &deletion.key,
                    flower_sdk::Value::from("second removal"),
                )?;
                ctx.delete(roots, &deletion.key)
            }
            Some("second removal") => ctx.set(
                roots,
                &flower_sdk::Value::from("archive"),
                deletion.value.clone(),
            ),
            _ => Ok(()),
        }
    }

    static REPEATED_REMOVAL: flower_sdk::Retention = flower_sdk::Retention {
        name: "remove_restored_root",
        source: "roots",
        retain: remove_restored_root,
    };
    pub struct CatchInHook;
    impl flower_sdk::features::TypedTrigger for CatchInHook {
        type Source = Roots;
        const NAME: &'static str = "catch_in_hook";
        fn run(
            ctx: &mut MutationCtx<'_, '_>,
            _key: String,
            before: Option<String>,
            after: Option<String>,
        ) -> Result<()> {
            use flower_sdk::ReadCtx;
            if matches!(before.as_deref(), Some("poison" | "replace_failure")) && after.is_none() {
                // A failed operation in the final commit callback is fatal
                // even if the guest discards its returned error.
                let _ = ctx.host_op(
                    flower_sdk::HostOp::SqlWrite,
                    flower_sdk::Value::from("x".repeat(400_000)),
                );
                if before.as_deref() == Some("replace_failure") {
                    return Err(flower_sdk::fail("hook_failed", "another failure"));
                }
            }
            Ok(())
        }
    }

    use flower_sdk::features::TypedTrigger;
    pub static APP: App = App::new(&[
        &Roots,
        &Links,
        &Leaves,
        &REMOVE,
        &SEED,
        &BOUNDED,
        &ORDINARY,
        &SEED_HOOK,
        &CatchInHook::TRIGGER,
        &REPEATED_REMOVAL,
    ]);
}

#[test]
fn indirect_fk_work_is_fatal_before_publishing_a_prefix_in_either_generation() {
    for indirect in [false, true] {
        let path = std::env::temp_dir().join(format!(
            "flower-sql-delete-fanout-{indirect}-{}",
            std::process::id()
        ));
        let mut engine = Engine::new(GroupStore::create(&path).unwrap());
        let rt = NativeRuntime::new(&app::APP);
        engine
            .deploy(
                b"db",
                "app",
                [86; 32],
                b"",
                &rt.manifest().unwrap(),
                Box::new(rt),
            )
            .unwrap();
        let seed = Value::Object([("indirect".into(), Value::Bool(indirect))].into());
        let empty = Value::Object(Default::default());
        let options = MutationOptions::default();
        engine
            .invoke_mutation(b"db", "app", "seed", &seed, &options)
            .unwrap();
        let roots_and_children = |engine: &Engine| {
            let snap = engine.snapshot().unwrap();
            ["roots", "links", "leaves"].map(|name| {
                let col = snap
                    .intern_id(b"db", format!("app\0{name}").as_bytes())
                    .unwrap()
                    .unwrap();
                snap.scan_records(b"db", col, None, None, None, false)
                    .unwrap()
                    .len()
            })
        };
        let seeded = roots_and_children(&engine);
        assert_eq!(seeded, if indirect { [1, 1, 64] } else { [1, 65, 0] });
        let error = engine
            .invoke_mutation(b"db", "app", "bounded", &empty, &options)
            .unwrap_err();
        assert_eq!(error.code, "budget_exhausted", "{error:?}");
        assert_eq!(roots_and_children(&engine), seeded);
        engine
            .invoke_mutation(b"db", "app", "ordinary", &empty, &options)
            .unwrap();
        assert_eq!(roots_and_children(&engine), [0, 0, 0]);
        drop(engine);
        std::fs::remove_file(path).unwrap();
    }
}

#[test]
fn a_second_removal_of_the_same_key_is_handed_to_retention() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = Engine::new(GroupStore::create(dir.path().join("db")).unwrap());
    let rt = NativeRuntime::new(&app::APP);
    engine
        .deploy(
            b"db",
            "app",
            [87; 32],
            b"",
            &rt.manifest().unwrap(),
            Box::new(rt),
        )
        .unwrap();
    let options = MutationOptions::default();
    let seed = Value::Object([("mode".into(), Value::from("first removal"))].into());
    engine
        .invoke_mutation(b"db", "app", "seed_hook", &seed, &options)
        .unwrap();
    let direct = engine
        .invoke_mutation(
            b"db",
            "app",
            "bounded",
            &Value::Object(Default::default()),
            &options,
        )
        .unwrap();
    assert_eq!(direct, Value::Number(1.0));
    let read = engine.snapshot().unwrap();
    let id = read.intern_id(b"db", b"app\0roots").unwrap().unwrap();
    assert_eq!(
        read.get_record(b"db", id, br#""archive""#)
            .unwrap()
            .as_deref(),
        Some(br#""second removal""#.as_slice())
    );
}

#[test]
fn caught_fatal_in_the_last_deletion_trigger_aborts_publication() {
    let path = std::env::temp_dir().join(format!(
        "flower-sql-delete-hook-fuel-{}",
        std::process::id()
    ));
    let mut engine = Engine::new(GroupStore::create(&path).unwrap());
    let rt = NativeRuntime::new(&app::APP);
    engine
        .deploy(
            b"db",
            "app",
            [87; 32],
            b"",
            &rt.manifest().unwrap(),
            Box::new(rt),
        )
        .unwrap();
    let empty = Value::Object(Default::default());
    let opts = MutationOptions::default();
    for mode in ["poison", "replace_failure"] {
        let args = Value::Object([("mode".into(), Value::from(mode))].into());
        engine
            .invoke_mutation(b"db", "app", "seed_hook", &args, &opts)
            .unwrap();
        let error = engine
            .invoke_mutation(b"db", "app", "bounded", &empty, &opts)
            .unwrap_err();
        assert_eq!(error.code, "budget_exhausted");
        let read = engine.snapshot().unwrap();
        let id = read.intern_id(b"db", b"app\0roots").unwrap().unwrap();
        assert!(read.get_record(b"db", id, br#""r""#).unwrap().is_some());
    }
    drop(engine);
    std::fs::remove_file(path).unwrap();
}
