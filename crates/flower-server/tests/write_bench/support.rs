//! Shared historical fixtures for the release measurements. Copy this directory
//! and its test driver to an older checkout to run the identical workload.
use std::{collections::BTreeSet, sync::Arc, time::Duration};

use flower_cluster::{
    network::{InProcessFactory, Registry},
    node::Node,
    statemachine::RuntimeFactory,
};
use flower_engine::{
    engine::{Engine, MutationOptions},
    runtime::{NativeRuntime, Runtime},
    storage::GroupStore,
};
use flower_sdk::{App, FlowerType, Value};
use flower_server::watch::{Hub, HubMessage};
use tokio::sync::{mpsc, watch};

pub mod app {
    use flower_sdk::{Component, SqlBudget, SqlQuery, prelude::*};

    #[derive(FlowerType)]
    pub struct Task {
        pub project: String,
        pub owner: String,
    }

    #[collection(name = "tasks", key = String, value = Task,
        index(name = "by_project", fields(project), types(String)))]
    pub struct Tasks;

    #[derive(FlowerType)]
    pub struct Id {
        pub id: String,
    }
    #[derive(FlowerType)]
    pub struct Project {
        pub project: String,
    }
    #[derive(FlowerType)]
    pub struct Owner {
        pub owner: String,
    }

    const BUDGET: SqlBudget = SqlBudget::new(129, 1_000_000, 1_000_000);
    pub static BY_KEY: SqlQuery<Id, Owner> = SqlQuery::new(
        "one",
        "SELECT owner FROM tasks WHERE _key = :id LIMIT 1",
        BUDGET,
    )
    .require_index();
    pub static BY_PROJECT: SqlQuery<Project, Owner> = SqlQuery::new(
        "group",
        "SELECT owner FROM tasks WHERE project = :project ORDER BY _key LIMIT 129",
        BUDGET,
    )
    .require_index();

    #[query(http)]
    pub fn rust_key(ctx: &mut QueryCtx<'_, '_>, id: String) -> Result<Option<Task>> {
        Tasks::get(ctx, &id)
    }
    #[query(http)]
    pub fn sql_key(ctx: &mut QueryCtx<'_, '_>, id: String) -> Result<Vec<Owner>> {
        BY_KEY.run(ctx, &Id { id })
    }
    #[query(http)]
    pub fn sql_index(ctx: &mut QueryCtx<'_, '_>, project: String) -> Result<Vec<Owner>> {
        BY_PROJECT.run(ctx, &Project { project })
    }
    #[mutation(http)]
    pub fn put(
        ctx: &mut MutationCtx<'_, '_>,
        id: String,
        project: String,
        owner: String,
    ) -> Result<()> {
        Tasks::set(ctx, &id, &Task { project, owner })
    }
    #[mutation]
    pub fn seed(
        ctx: &mut MutationCtx<'_, '_>,
        project: String,
        start: u32,
        count: u32,
    ) -> Result<()> {
        let task = Task {
            project: project.clone(),
            owner: "a".into(),
        };
        for i in start..start + count {
            Tasks::set(ctx, &format!("{project}-{i:04}"), &task)?;
        }
        Ok(())
    }
    pub static BASE: [&dyn Component; 8] = [
        &Tasks,
        &BY_KEY,
        &BY_PROJECT,
        &RUST_KEY,
        &SQL_KEY,
        &SQL_INDEX,
        &PUT,
        &SEED,
    ];
    pub static APP: App = App::new(&[&BASE]);
}

pub fn engine(app: &'static App) -> (tempfile::TempDir, Engine) {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = Engine::new(GroupStore::create(dir.path().join("store")).unwrap());
    let runtime = NativeRuntime::new(app);
    let manifest = runtime.manifest().unwrap();
    engine
        .deploy(b"db", "app", [17; 32], b"", &manifest, Box::new(runtime))
        .unwrap();
    engine.reader().set_query_cache_bytes(0);
    (dir, engine)
}

pub fn seed_args(project: &str, start: u32, count: u32) -> Value {
    app::SeedArgs {
        project: project.into(),
        start,
        count,
    }
    .encode()
    .unwrap()
}

pub fn put_args(project: &str, owner: &str) -> Value {
    app::PutArgs {
        id: format!("{project}-0000"),
        project: project.into(),
        owner: owner.into(),
    }
    .encode()
    .unwrap()
}

pub fn run_seed(engine: &mut Engine, project: &str, count: u32) {
    for start in (0..count).step_by(100) {
        engine
            .invoke_mutation(
                b"db",
                "app",
                "seed",
                &seed_args(project, start, (count - start).min(100)),
                &MutationOptions::default(),
            )
            .unwrap();
    }
}

pub struct Factory(pub &'static App);
impl RuntimeFactory for Factory {
    fn build(
        &self,
        _db: &[u8],
        _module: &str,
        _wasm: &[u8],
        _manifest: &Value,
    ) -> Result<Box<dyn Runtime>, String> {
        Ok(Box::new(NativeRuntime::new(self.0)))
    }
}

pub async fn live(
    app: &'static App,
) -> (tempfile::TempDir, Arc<Node>, Arc<Hub>, watch::Sender<bool>) {
    let dir = tempfile::tempdir().unwrap();
    let registry = Registry::new();
    let node = Node::open(
        1,
        &dir.path().join("node"),
        Arc::new(openraft::Config::default()),
        InProcessFactory::new(registry.clone()),
        Arc::new(Factory(app)),
    )
    .await
    .unwrap();
    registry.register_peer(node.peer_service());
    node.initialize(BTreeSet::from([1])).await.unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        while node.status().leader != Some(1) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let manifest = NativeRuntime::new(app).manifest().unwrap();
    node.deploy(b"db", "app", [17; 32], b"", &manifest)
        .await
        .unwrap();
    let node = Arc::new(node);
    let hub = Arc::new(Hub::new(node.clone()));
    let (stop, stopped) = watch::channel(false);
    tokio::spawn(hub.clone().run(stopped));
    (dir, node, hub, stop)
}

pub async fn owner_event(rx: &mut mpsc::Receiver<HubMessage>, owner: &str, count: usize) {
    let event = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let HubMessage::Snapshot(event) = event else {
        panic!("unexpected watch message {event:?}")
    };
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&event.value).unwrap();
    assert_eq!(rows.len(), count);
    assert!(rows.iter().all(|r| r["owner"] == owner));
}

pub fn rounds() -> usize {
    std::env::var("FLOWER_MEASURE_ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(100)
}

pub fn samples(
    case: &str,
    n: usize,
    foreign: usize,
    times: Vec<Duration>,
    metrics: serde_json::Value,
) {
    let ns: Vec<_> = times.iter().map(|t| t.as_nanos() as u64).collect();
    println!(
        "FLOWER_MEASURE {}",
        serde_json::json!({"case":case,"targets":n,"foreign":foreign,"ns":ns,"metrics":metrics})
    );
}
