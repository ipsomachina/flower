//! Testing a module in-process: the real engine, the module's own Rust
//! code, no Wasm build and no server.

// ANCHOR: test
use flower_engine::engine::{CallOptions, Engine, MutationOptions};
use flower_engine::runtime::NativeRuntime;
use flower_engine::storage::GroupStore;
use flower_sdk::{FlowerType, Value};
use tasks::{ADD_TASK, AddTaskArgs, COMPLETE_TASK, CompleteTaskArgs, OPEN_TASKS, OpenTask};

fn open(engine: &mut Engine) -> Vec<OpenTask> {
    let args = Value::Object(Default::default());
    let open = engine
        .invoke_query(
            b"demo",
            "tasks",
            OPEN_TASKS.name,
            &args,
            &CallOptions::default(),
        )
        .unwrap();
    Vec::decode(open).unwrap()
}

#[test]
fn completing_a_task_closes_it() {
    let path = std::env::temp_dir().join(format!("tasks-{}.redb", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let mut engine = Engine::new(GroupStore::create(&path).unwrap());
    let runtime = NativeRuntime::new(&tasks::APP);
    let manifest = runtime.manifest().unwrap();
    engine
        .deploy(b"demo", "tasks", [0; 32], b"", &manifest, Box::new(runtime))
        .unwrap();

    // The argument structs `#[mutation]` derived encode the calls.
    let add = AddTaskArgs {
        id: "milk".to_string(),
        title: "Buy milk".to_string(),
    }
    .encode()
    .unwrap();
    let options = MutationOptions::default();
    engine
        .invoke_mutation(b"demo", "tasks", ADD_TASK.name, &add, &options)
        .unwrap();
    let milk = OpenTask {
        id: "milk".to_string(),
        title: "Buy milk".to_string(),
    };
    assert_eq!(open(&mut engine), [milk]);

    let again = engine.invoke_mutation(b"demo", "tasks", ADD_TASK.name, &add, &options);
    assert_eq!(again.unwrap_err().code, "TASK_EXISTS");

    let done = CompleteTaskArgs {
        id: "milk".to_string(),
    }
    .encode()
    .unwrap();
    engine
        .invoke_mutation(b"demo", "tasks", COMPLETE_TASK.name, &done, &options)
        .unwrap();
    assert!(open(&mut engine).is_empty());

    drop(engine);
    let _ = std::fs::remove_file(&path);
}
// ANCHOR_END: test

#[test]
fn page_size_controls_each_read_without_truncating_the_list() {
    let path = std::env::temp_dir().join(format!("tasks-pages-{}.redb", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let mut engine = Engine::new(GroupStore::create(&path).unwrap());
    let runtime = NativeRuntime::new(&tasks::APP);
    let manifest = runtime.manifest().unwrap();
    engine
        .deploy(b"demo", "tasks", [0; 32], b"", &manifest, Box::new(runtime))
        .unwrap();

    let mut expected = Vec::new();
    for i in 0..102 {
        let task = AddTaskArgs {
            id: format!("{i:03}"),
            title: format!("Task {i}"),
        };
        engine
            .invoke_mutation(
                b"demo",
                "tasks",
                ADD_TASK.name,
                &task.encode().unwrap(),
                &MutationOptions::default(),
            )
            .unwrap();
        expected.push(OpenTask {
            id: task.id,
            title: task.title,
        });
    }
    // An empty argument object still works. Six full pages of 17 need a
    // final empty read, while 100 leaves a short last page.
    assert_eq!(open(&mut engine), expected);
    let query = |page_size| {
        let args = tasks::OpenTasksArgs {
            page_size: Some(page_size),
        };
        engine.invoke_query(
            b"demo",
            "tasks",
            OPEN_TASKS.name,
            &args.encode().unwrap(),
            &CallOptions::default(),
        )
    };
    for size in [17, 100, 10_000] {
        assert_eq!(
            Vec::<OpenTask>::decode(query(size).unwrap()).unwrap(),
            expected
        );
    }
    for size in [0, 10_001] {
        assert_eq!(query(size).unwrap_err().code, "INVALID_ARGUMENT");
    }
    drop(engine);
    let _ = std::fs::remove_file(path);
}
