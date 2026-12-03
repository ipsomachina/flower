//! Exercise named set writes and reactive FK joins through a real Raft node.
extern crate alloc;

#[allow(dead_code)]
#[path = "write_bench/support.rs"]
mod support;

use flower_cluster::{
    node::Node,
    types::{ResponseOutcome, WriteResponse},
};
use flower_engine::engine::{CallOptions, MutationOptions};
use flower_sdk::{Failure, SqlBudget, SqlQuery, SqlWrite, Value, prelude::*};
use flower_server::watch::{Hub, HubEvent, HubMessage};
use serde_json::{Value as Json, json};
use std::time::Duration;
use tokio::sync::mpsc::{Receiver, error::TryRecvError};

#[derive(FlowerType)]
pub struct Parent {
    cohort: String,
    name: String,
}
#[derive(FlowerType)]
pub struct Child {
    lane: String,
    parent: Option<String>,
}

#[collection(name = "parents", key = String, value = Parent,
    index(name = "by_cohort", fields(cohort)))]
pub struct Parents;
#[collection(name = "children", key = String, value = Child,
    index(name = "by_lane", fields(lane)),
    index(name = "by_parent", fields(parent)),
    reference(target = Parents, fields(parent), on_delete = set_null))]
pub struct Children;
#[collection(name = "ticks", key = String, value = String)]
pub struct Ticks;

#[derive(FlowerType)]
pub struct Lane {
    lane: String,
}
#[derive(FlowerType)]
pub struct Cohort {
    cohort: String,
}
#[derive(FlowerType)]
pub struct Rename {
    cohort: String,
    name: String,
}
#[derive(FlowerType)]
pub struct Matched {
    child: String,
    parent: String,
    name: String,
}
#[derive(FlowerType)]
pub struct Preserved {
    child: String,
    parent: Option<String>,
    name: Option<String>,
}

const BUDGET: SqlBudget = SqlBudget::new(32, 1_000_000, 1_000_000);
static INNER: SqlQuery<Lane, Matched> = SqlQuery::new(
    "inner_plan",
    "SELECT c._key AS child, p._key AS parent, p.name AS name
     FROM children AS c INNER JOIN parents AS p ON c.parent = p._key
     WHERE c.lane = :lane ORDER BY c._key LIMIT 16",
    BUDGET,
)
.require_index();
static LEFT: SqlQuery<Lane, Preserved> = SqlQuery::new(
    "left_plan",
    "SELECT c._key AS child, p._key AS parent, p.name AS name
     FROM children AS c LEFT JOIN parents AS p ON c.parent = p._key
     WHERE c.lane = :lane ORDER BY c._key LIMIT 16",
    BUDGET,
)
.require_index();
static RENAME: SqlWrite<Rename> = SqlWrite::new(
    "rename_parents",
    "UPDATE parents SET name = :name WHERE cohort = :cohort",
    BUDGET,
    4,
);
static REMOVE: SqlWrite<Cohort> = SqlWrite::new(
    "remove_parents",
    "DELETE FROM parents WHERE cohort = :cohort",
    BUDGET,
    4,
);

#[query]
pub fn matched(ctx: &mut QueryCtx<'_, '_>, lane: String) -> Result<Vec<Matched>> {
    INNER.run(ctx, &Lane { lane })
}
#[query]
pub fn preserved(ctx: &mut QueryCtx<'_, '_>, lane: String) -> Result<Vec<Preserved>> {
    LEFT.run(ctx, &Lane { lane })
}
#[derive(FlowerType)]
pub struct Stored {
    parents: Vec<Option<Parent>>,
    children: Vec<Option<Child>>,
}
#[query]
pub fn stored(ctx: &mut QueryCtx<'_, '_>) -> Result<Stored> {
    let mut parents = Vec::new();
    for key in ["p1", "p2", "p3"] {
        parents.push(Parents::get(ctx, &key.into())?);
    }
    let mut children = Vec::new();
    for key in ["a", "b", "c", "d"] {
        children.push(Children::get(ctx, &key.into())?);
    }
    Ok(Stored { parents, children })
}
#[query]
pub fn marker(ctx: &mut QueryCtx<'_, '_>) -> Result<Option<String>> {
    Ticks::get(ctx, &"clock".into())
}
#[mutation]
pub fn recover(ctx: &mut MutationCtx<'_, '_>, delete: bool, value: String) -> Result<u32> {
    let clock = "clock".into();
    Ticks::set(ctx, &clock, &"before-savepoint".into())?;
    let count = match ctx.try_mutation(
        "",
        "change",
        &ChangeArgs {
            delete,
            abort: true,
        }
        .encode()?,
    ) {
        Ok(flower_sdk::CallOutcome::Failure(failure)) if failure.code == "discard_batch" => {
            u32::decode(failure.details.ok_or_else(|| {
                flower_sdk::fail(
                    "missing_count",
                    "nested rollback must report its direct targets",
                )
            })?)?
        }
        Ok(flower_sdk::CallOutcome::Failure(failure))
        | Err(flower_sdk::CallError::Host(failure)) => return Err(failure),
        Ok(flower_sdk::CallOutcome::Success(_)) => {
            return Err(flower_sdk::fail(
                "expected_rollback",
                "nested call should have rolled back",
            ));
        }
    };
    Ticks::set(ctx, &clock, &value)?;
    Ok(count)
}
#[mutation]
pub fn seed(ctx: &mut MutationCtx<'_, '_>) -> Result<()> {
    for (id, cohort) in [("p1", "target"), ("p2", "target"), ("p3", "foreign")] {
        Parents::set(
            ctx,
            &id.into(),
            &Parent {
                cohort: cohort.into(),
                name: id.into(),
            },
        )?;
    }
    for (id, parent) in [("a", "p1"), ("b", "p1"), ("c", "p2"), ("d", "p3")] {
        Children::set(
            ctx,
            &id.into(),
            &Child {
                parent: Some(parent.into()),
                lane: "all".into(),
            },
        )?;
    }
    Ok(())
}
#[mutation]
pub fn change(ctx: &mut MutationCtx<'_, '_>, delete: bool, abort: bool) -> Result<u32> {
    let count = if delete {
        REMOVE.run(
            ctx,
            &Cohort {
                cohort: "target".into(),
            },
        )?
    } else {
        RENAME.run(
            ctx,
            &Rename {
                cohort: "target".into(),
                name: "renamed".into(),
            },
        )?
    };
    if abort {
        return Err(Failure::with_details(
            "discard_batch",
            "discard staged writes",
            count.encode()?,
        ));
    }
    Ok(count)
}

static APP: App = App::new(&[
    &Parents, &Children, &Ticks, &INNER, &LEFT, &RENAME, &REMOVE, &MATCHED, &PRESERVED, &MARKER,
    &RECOVER, &SEED, &CHANGE, &STORED,
]);

fn args(value: Json) -> Value {
    flower_engine::json::parse_value(&serde_json::to_vec(&value).unwrap()).unwrap()
}
async fn mutate(node: &Node, method: &str, params: Json) -> WriteResponse {
    node.mutate(
        b"db",
        "app",
        method,
        &args(params),
        &MutationOptions::default(),
    )
    .await
    .unwrap()
}
async fn watch(hub: &Hub, method: &str, params: Json) -> (HubEvent, Receiver<HubMessage>) {
    hub.subscribe_with(
        b"db",
        "app",
        method,
        &args(params),
        &CallOptions::default(),
        false,
    )
    .await
    .unwrap()
}
async fn event(rx: &mut Receiver<HubMessage>) -> HubEvent {
    let received = tokio::time::timeout(Duration::from_secs(8), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let HubMessage::Snapshot(event) = received else {
        panic!("expected full snapshot: {received:?}")
    };
    event
}
fn rows(event: &HubEvent) -> Json {
    serde_json::from_slice(&event.value).unwrap()
}
fn expected(renamed: bool, deleted: bool, left: bool) -> Json {
    let mut result = Vec::new();
    for (child, parent) in [("a", "p1"), ("b", "p1"), ("c", "p2"), ("d", "p3")] {
        if deleted && parent != "p3" {
            if left {
                result.push(json!({"child":child,"parent":null,"name":null}));
            }
        } else {
            let name = if renamed && parent != "p3" {
                "renamed"
            } else {
                parent
            };
            result.push(json!({"child":child,"parent":parent,"name":name}));
        }
    }
    Json::Array(result)
}
async fn assert_storage(node: &Node, renamed: bool, removed: bool) {
    let parents: Vec<_> = ["p1", "p2", "p3"]
        .into_iter()
        .map(|id| {
            let target = id != "p3";
            if target && removed {
                Json::Null
            } else {
                json!({"cohort":if target { "target" } else { "foreign" },
                   "name": if target && renamed { "renamed" } else { id }})
            }
        })
        .collect();
    let children: Vec<_> = ["p1","p1","p2","p3"].into_iter().map(|id| {
        json!({"lane":"all","parent": if removed && id != "p3" { None } else { Some(id) }})
    }).collect();
    let stored = node
        .query(
            b"db",
            "app",
            "stored",
            &args(json!({})),
            &CallOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(stored, args(json!({"parents":parents,"children":children})));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn joins_publish_complete_set_writes_and_stay_silent_on_rollback() {
    let (_dir, node, hub, _stop) = support::live(&APP).await;
    assert_eq!(
        mutate(&node, "seed", json!({})).await.outcome,
        ResponseOutcome::Value(b"null".to_vec())
    );
    let (inner, mut inner_rx) = watch(&hub, "matched", json!({"lane":"all"})).await;
    let (left, mut left_rx) = watch(&hub, "preserved", json!({"lane":"all"})).await;
    let (_, mut marker_rx) = watch(&hub, "marker", json!({})).await;
    assert_eq!(rows(&inner), expected(false, false, false));
    assert_eq!(rows(&left), expected(false, false, true));
    for delete in [false, true] {
        let start = hub.evaluations();
        let aborted = mutate(&node, "change", json!({"abort":true,"delete":delete})).await;
        let ResponseOutcome::Failure(bytes) = aborted.outcome else {
            panic!("expected rollback")
        };
        let failure =
            flower_sdk::abi::decode_envelope(flower_engine::json::parse_value(&bytes).unwrap())
                .unwrap_err();
        assert_eq!(failure.code, "discard_batch");
        assert_eq!(failure.details, Some(Value::Number(2.0)));
        // Repeat the write in a caught savepoint. Only the surrounding marker
        // commits, and its notification synchronizes the Hub pump.
        let token = if delete {
            "after-delete"
        } else {
            "after-rename"
        };
        let tick = mutate(&node, "recover", json!({"delete":delete,"value":token})).await;
        assert_eq!(tick.outcome, ResponseOutcome::Value(b"2".to_vec()));
        let barrier = event(&mut marker_rx).await;
        assert_eq!(barrier.revision, tick.revision);
        assert_eq!(rows(&barrier), json!(token));
        assert_eq!(hub.evaluations(), start + 1);
        assert_eq!(inner_rx.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(left_rx.try_recv(), Err(TryRecvError::Empty));
        for (method, is_left) in [("matched", false), ("preserved", true)] {
            let state = node
                .query(
                    b"db",
                    "app",
                    method,
                    &args(json!({"lane":"all"})),
                    &CallOptions::default(),
                )
                .await
                .unwrap();
            assert_eq!(state, args(expected(delete, false, is_left)));
        }

        assert_storage(&node, delete, false).await;
        let committed = mutate(&node, "change", json!({"abort":false,"delete":delete})).await;
        assert_eq!(committed.outcome, ResponseOutcome::Value(b"2".to_vec()));
        for (rx, is_left) in [(&mut inner_rx, false), (&mut left_rx, true)] {
            let update = event(rx).await;
            assert_eq!(update.revision, committed.revision);
            assert_eq!(rows(&update), expected(true, delete, is_left));
            assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
        }
        assert_eq!(hub.evaluations(), start + 3);
        assert_storage(&node, true, delete).await;
    }
}
