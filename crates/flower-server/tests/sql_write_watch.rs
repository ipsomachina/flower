//! A normal index-backed watch observes the outcome of an entire set write.
extern crate alloc;

#[allow(dead_code)]
#[path = "write_bench/support.rs"]
mod support;

use flower_cluster::{node::Node, types::ResponseOutcome};
use flower_engine::engine::{CallOptions, MutationOptions};
use flower_sdk::{Failure, SqlBudget, SqlWrite, Value, prelude::*};
use flower_server::watch::{Hub, HubEvent, HubMessage};
use serde_json::{Value as Json, json};
use std::time::Duration;
use tokio::sync::mpsc::{Receiver, error::TryRecvError};

static DELETE: SqlWrite<support::app::Project> = SqlWrite::new(
    "clear_project",
    "DELETE FROM tasks WHERE project = :project",
    SqlBudget::new(32, 1_000_000, 1_000_000),
    32,
);

#[mutation]
fn clear(ctx: &mut MutationCtx<'_, '_>, project: String) -> Result<u32> {
    DELETE.run(ctx, &support::app::Project { project })
}

#[mutation]
fn abort_clear(ctx: &mut MutationCtx<'_, '_>, project: String) -> Result<()> {
    let count = DELETE.run(ctx, &support::app::Project { project })?;
    Err(Failure::with_details(
        "abort_clear",
        "discard the staged deletion",
        count.encode()?,
    ))
}

static APP: App = App::new(&[&support::app::BASE, &DELETE, &CLEAR, &ABORT_CLEAR]);

fn group(project: &str) -> Value {
    support::app::Project {
        project: project.into(),
    }
    .encode()
    .unwrap()
}

async fn subscribe(hub: &Hub, project: &str) -> (HubEvent, Receiver<HubMessage>) {
    hub.subscribe_with(
        b"db",
        "app",
        "sql_index",
        &group(project),
        &CallOptions::default(),
        false,
    )
    .await
    .unwrap()
}

async fn next(rx: &mut Receiver<HubMessage>) -> HubEvent {
    let message = tokio::time::timeout(Duration::from_secs(8), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let HubMessage::Snapshot(event) = message else {
        panic!("expected full snapshot, got {message:?}")
    };
    event
}

fn assert_owners(event: &HubEvent, owner: &str, count: usize) {
    let rows = serde_json::from_slice::<Vec<Json>>(&event.value).unwrap();
    assert_eq!(rows, vec![json!({"owner":owner}); count]);
}

async fn seed(node: &Node, project: &str, count: u32) {
    let response = node
        .mutate(
            b"db",
            "app",
            "seed",
            &support::seed_args(project, 0, count),
            &MutationOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(response.outcome, ResponseOutcome::Value(b"null".to_vec()));
}

async fn change_other(node: &Node, rx: &mut Receiver<HubMessage>, owner: &str) {
    let written = node
        .mutate(
            b"db",
            "app",
            "put",
            &support::put_args("other", owner),
            &MutationOptions::default(),
        )
        .await
        .unwrap();
    let event = next(rx).await;
    assert_eq!(event.revision, written.revision);
    assert_owners(&event, owner, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watch_publishes_one_committed_deletion_and_nothing_for_rollback_or_retry() {
    let (_dir, node, hub, _stop) = support::live(&APP).await;
    seed(&node, "watched", 4).await;
    seed(&node, "other", 1).await;
    let (initial, mut watched) = subscribe(&hub, "watched").await;
    let (foreign, mut other) = subscribe(&hub, "other").await;
    assert_owners(&initial, "a", 4);
    assert_owners(&foreign, "a", 1);

    let evaluations = hub.evaluations();
    let params = group("watched");
    let rollback = node
        .mutate(
            b"db",
            "app",
            "abort_clear",
            &params,
            &MutationOptions::default(),
        )
        .await
        .unwrap();
    let ResponseOutcome::Failure(bytes) = rollback.outcome else {
        panic!("expected replicated rollback, got {:?}", rollback.outcome)
    };
    let envelope = flower_engine::json::parse_value(&bytes).unwrap();
    let failure = flower_sdk::abi::decode_envelope(envelope).unwrap_err();
    assert_eq!(failure.code, "abort_clear");
    assert_eq!(failure.details, Some(Value::Number(4.0)));
    // Observing a later committed change on a second bucket lets the pump
    // process the rollback without relying on a delay to assert silence.
    change_other(&node, &mut other, "after-rollback").await;
    assert_eq!(watched.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(hub.evaluations(), evaluations + 1);

    let once = MutationOptions {
        idempotency_key: Some(b"clear-once".to_vec()),
        ..Default::default()
    };
    let deleted = node
        .mutate(b"db", "app", "clear", &params, &once)
        .await
        .unwrap();
    assert_eq!(deleted.outcome, ResponseOutcome::Value(b"4".to_vec()));
    let empty = next(&mut watched).await;
    assert_eq!(empty.revision, deleted.revision);
    assert_owners(&empty, "", 0);
    assert_eq!(hub.evaluations(), evaluations + 2);
    assert_eq!(other.try_recv(), Err(TryRecvError::Empty));

    seed(&node, "watched", 2).await;
    assert_owners(&next(&mut watched).await, "a", 2);
    let replay = node
        .mutate(b"db", "app", "clear", &params, &once)
        .await
        .unwrap();
    assert_eq!(replay.outcome, deleted.outcome);
    let after_replay = node
        .query(b"db", "app", "sql_index", &params, &CallOptions::default())
        .await
        .unwrap();
    assert_eq!(after_replay.as_array().unwrap().len(), 2);
    change_other(&node, &mut other, "after-retry").await;
    assert_eq!(watched.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(hub.evaluations(), evaluations + 4);
}
