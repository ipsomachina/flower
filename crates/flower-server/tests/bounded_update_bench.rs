//! SQL UPDATE and a hand-written indexed Rust mutation; both commit once.
//! Run with cargo test --release -p flower-server --test bounded_update_bench -- --ignored --nocapture --test-threads 1
extern crate alloc;
#[path = "write_bench/allocations.rs"]
mod allocations;
#[allow(dead_code)]
#[path = "write_bench/support.rs"]
mod support;
#[path = "write_bench/workload.rs"]
mod workload;

use flower_sdk::{SqlBudget, SqlWrite, prelude::*};
use support::app::Tasks;

#[derive(FlowerType)]
pub struct Params {
    pub project: String,
    pub new_owner: String,
}
static UPDATE: SqlWrite<Params> = SqlWrite::new(
    "reassign",
    "UPDATE tasks SET owner = :new_owner WHERE project = :project",
    SqlBudget::new(129, 1_000_000, 1_000_000),
    128,
);
#[mutation]
pub fn sql_update(
    ctx: &mut MutationCtx<'_, '_>,
    project: String,
    new_owner: String,
) -> Result<u32> {
    UPDATE.run(ctx, &Params { project, new_owner })
}
#[mutation]
pub fn rust_update(
    ctx: &mut MutationCtx<'_, '_>,
    project: String,
    new_owner: String,
) -> Result<u32> {
    let page = Tasks::BY_PROJECT.prefix((project,)).page(ctx, 129)?;
    if page.rows.len() > 128 || page.cursor.is_some() {
        return Err(fail("target_limit", "at most 128 targets"));
    }
    let count = page.rows.len() as u32;
    for row in page.rows {
        let mut task = row.value;
        task.owner.clone_from(&new_owner);
        Tasks::set(ctx, &row.key, &task)?;
    }
    Ok(count)
}
static APP: App = App::new(&[&support::app::BASE, &UPDATE, &SQL_UPDATE, &RUST_UPDATE]);
fn operation() -> workload::Operation {
    workload::Operation {
        app: &APP,
        methods: ["rust_update", "sql_update"],
        args: |p| {
            Params {
                project: p.into(),
                new_owner: "b".into(),
            }
            .encode()
            .unwrap()
        },
        survivors: |n| n,
    }
}
#[test]
#[ignore = "release measurement"]
fn update_indexed_groups() {
    workload::isolated(&operation());
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "release measurement"]
async fn update_mixed() {
    workload::mixed(&operation()).await;
}
