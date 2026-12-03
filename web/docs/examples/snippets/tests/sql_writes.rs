//! Indexed task writes and replication through the Wasm host.
use doc_snippets::collections::{
    DueBetweenArgs, Priority, Project, PutProjectArgs, PutTaskArgs, ReassignTasksArgs,
    RemoveTasksArgs, Task,
};
use flower_engine::{
    engine::{CallOptions, Engine, MutationOptions, PrepareOutcome},
    runtime::wasm::WasmBackend,
    storage::GroupStore,
};
use flower_sdk::{FlowerType, Value};
use std::path::Path;

fn replicate(
    engines: &mut [Engine; 2],
    position: &mut u64,
    name: &str,
    args: &Value,
    options: &MutationOptions,
) -> Value {
    let PrepareOutcome::Patch(prepared) = engines[0]
        .prepare_mutation(b"db", "app", name, args, options)
        .unwrap()
    else {
        panic!("expected a new journal for {name}");
    };
    let expected = prepared.outcome.unwrap();
    *position += 1;
    for engine in engines {
        let applied = engine
            .apply_patch_at(&prepared.patch, *position, 10_000)
            .unwrap();
        assert_eq!(applied.result.as_ref(), Ok(&expected));
    }
    expected
}

#[test]
fn task_write_example_runs_in_wasm() {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let target = workspace.join("target/sql-writes-guest");
    let build = std::process::Command::new(env!("CARGO"))
        .current_dir(workspace)
        .env("CARGO_TARGET_DIR", &target)
        .args([
            "build",
            "--locked",
            "--release",
            "--target",
            "wasm32-unknown-unknown",
            "-p",
            "doc-snippets",
        ])
        .output()
        .unwrap();
    assert!(
        build.status.success(),
        "{}",
        String::from_utf8_lossy(&build.stderr)
    );
    let wasm =
        std::fs::read(target.join("wasm32-unknown-unknown/release/doc_snippets.wasm")).unwrap();
    let stores = tempfile::tempdir().unwrap();
    let mut engines = ["leader", "follower"].map(|role| {
        let db = stores.path().join(role);
        let mut runtime = WasmBackend::new().unwrap();
        runtime.register("app", &wasm).unwrap();
        let manifest = runtime.manifest("app").unwrap();
        let mut engine = Engine::new(GroupStore::create(db).unwrap());
        engine
            .deploy(b"db", "app", [42; 32], &wasm, &manifest, Box::new(runtime))
            .unwrap();
        engine
    });
    let mut position = 0;
    let mutation = MutationOptions {
        call: CallOptions {
            timestamp_ms: Some(10_000),
            ..Default::default()
        },
        ..Default::default()
    };
    for id in ["one", "two"] {
        let args = PutProjectArgs {
            id: id.into(),
            project: Project { name: id.into() },
        };
        replicate(
            &mut engines,
            &mut position,
            "put_project",
            &args.encode().unwrap(),
            &mutation,
        );
    }
    for (id, project) in [("a", "one"), ("b", "one"), ("c", "two")] {
        let task = Task {
            project: project.into(),
            title: id.into(),
            owner: "old".into(),
            priority: Priority::Normal,
            due: 7,
            tags: Vec::new(),
            notes: None,
        };
        let args = PutTaskArgs {
            id: id.into(),
            task,
        };
        replicate(
            &mut engines,
            &mut position,
            "put_task",
            &args.encode().unwrap(),
            &mutation,
        );
    }
    let titles = |engine: &Engine, owner: &str| {
        let args = DueBetweenArgs {
            owner: owner.into(),
            since: 0,
            until: 10,
            after: None,
        };
        let result = engine
            .invoke_query(
                b"db",
                "app",
                "due_between",
                &args.encode().unwrap(),
                &CallOptions::default(),
            )
            .unwrap();
        doc_snippets::collections::DuePage::decode(result)
            .unwrap()
            .titles
    };
    let explained = engines[0]
        .invoke_query(
            b"db",
            "app",
            "explain_reassign",
            &Value::Object(Default::default()),
            &CallOptions::default(),
        )
        .unwrap();
    assert_eq!(
        explained.as_object().unwrap()["index"],
        Value::from("by_project")
    );
    assert_eq!(titles(&engines[0], "old"), ["a", "b", "c"]);
    for (project, count) in [("missing", 0), ("one", 2), ("one", 2)] {
        let args = ReassignTasksArgs {
            project: project.into(),
            new_owner: "new".into(),
        };
        let result = replicate(
            &mut engines,
            &mut position,
            "reassign_tasks",
            &args.encode().unwrap(),
            &mutation,
        );
        assert_eq!(u32::decode(result).unwrap(), count);
    }
    assert_eq!(titles(&engines[0], "old"), ["c"]);
    assert_eq!(titles(&engines[0], "new"), ["a", "b"]);
    let args = |project: &str| {
        RemoveTasksArgs {
            project: project.into(),
        }
        .encode()
        .unwrap()
    };
    let result = replicate(
        &mut engines,
        &mut position,
        "remove_tasks",
        &args("absent"),
        &mutation,
    );
    assert_eq!(u32::decode(result).unwrap(), 0);

    let keyed = MutationOptions {
        idempotency_key: Some(b"remove-one".to_vec()),
        ..mutation
    };
    let result = replicate(
        &mut engines,
        &mut position,
        "remove_tasks",
        &args("one"),
        &keyed,
    );
    assert_eq!(u32::decode(result).unwrap(), 2);
    for engine in &mut engines {
        assert!(titles(engine, "new").is_empty());
        assert_eq!(titles(engine, "old"), ["c"]);
        let revision = engine.reader().revision(b"db").unwrap();
        let PrepareOutcome::Replayed(Ok(count), Some(receipt)) = engine
            .prepare_mutation(b"db", "app", "remove_tasks", &args("one"), &keyed)
            .unwrap()
        else {
            panic!("a retry must return the original receipt");
        };
        assert_eq!(u32::decode(count).unwrap(), 2);
        assert_eq!((receipt.position, receipt.revision), (position, revision));
        assert_eq!(engine.reader().revision(b"db").unwrap(), revision);
    }
}

#[test]
fn deployment_binds_each_write_to_its_declaring_catalog() {
    use flower_engine::{descriptors::load_module, runtime::NativeRuntime};
    let manifest = NativeRuntime::new(&doc_snippets::collections::APP)
        .manifest()
        .unwrap();
    let module = load_module(&manifest).unwrap();
    assert_eq!(module.sql_writes["tasks.reassign"].collection(), "tasks");
    assert_eq!(module.sql_writes["tasks.remove"].collection(), "tasks");
    assert!(module.sql.is_empty());

    for change in [
        "undeclared",
        "missing-index",
        "readonly",
        "duplicate",
        "scan",
        "missing-targets",
    ] {
        let Value::Object(mut root) = manifest.clone() else {
            unreachable!()
        };
        let Some(Value::Array(plans)) = root.get_mut("sql") else {
            unreachable!()
        };
        let Value::Object(plan) = &mut plans[0] else {
            unreachable!()
        };
        match change {
            "undeclared" => {
                plan.insert(
                    "statement".into(),
                    Value::from(
                        "UPDATE foreign_tasks SET owner = :new_owner WHERE project = :project",
                    ),
                );
            }
            "missing-index" => {
                plan.insert(
                    "statement".into(),
                    Value::from("UPDATE tasks SET owner = :new_owner WHERE title = :project"),
                );
            }
            "readonly" => {
                plan.remove("kind");
            }
            "duplicate" => plans.push(plans[0].clone()),
            "scan" => {
                plan.insert("allow_scan".into(), Value::Bool(true));
            }
            "missing-targets" => {
                plan.remove("targets");
            }
            _ => unreachable!(),
        }
        assert!(load_module(&Value::Object(root)).is_err(), "{change}");
    }
}
