//! SQL DELETE and a hand-written indexed Rust mutation; both commit once.
//! Run with cargo test --release -p flower-server --test bounded_delete_bench -- --ignored --nocapture --test-threads 1
extern crate alloc;
#[path = "write_bench/allocations.rs"]
mod allocations;
#[path = "write_bench/point_delete.rs"]
mod point_delete;
#[allow(dead_code)]
#[path = "write_bench/support.rs"]
mod support;
#[path = "write_bench/workload.rs"]
mod workload;

use flower_sdk::{CollectionRef, ReadCtx, SqlBudget, SqlWrite, prelude::*};
use support::app::{Project, Tasks};

static DELETE: SqlWrite<Project> = SqlWrite::new(
    "clear_project",
    "DELETE FROM tasks WHERE project = :project",
    SqlBudget::new(129, 1_000_000, 1_000_000),
    128,
);
#[mutation]
pub fn sql_delete(ctx: &mut MutationCtx<'_, '_>, project: String) -> Result<u32> {
    DELETE.run(ctx, &Project { project })
}
#[mutation]
pub fn rust_delete(ctx: &mut MutationCtx<'_, '_>, project: String) -> Result<u32> {
    // DELETE needs only the primary keys: avoid decoding the task bodies again
    // into Rust structs, or issuing a second get for each selected row.
    let collection = CollectionRef::local(Tasks::NAME);
    let bounds = Tasks::BY_PROJECT.prefix((project,)).bounds(129)?;
    let page = ctx.range(collection, Tasks::BY_PROJECT.name(), bounds)?;
    if page.rows.len() > 128 || page.cursor.is_some() {
        return Err(fail("target_limit", "at most 128 targets"));
    }
    let count = page.rows.len() as u32;
    for row in page.rows {
        ctx.delete(collection, &row.key)?;
    }
    Ok(count)
}
static APP: App = App::new(&[&support::app::BASE, &DELETE, &SQL_DELETE, &RUST_DELETE]);
fn operation() -> workload::Operation {
    workload::Operation {
        app: &APP,
        methods: ["rust_delete", "sql_delete"],
        args: |p| Project { project: p.into() }.encode().unwrap(),
        survivors: |_| 0,
    }
}
#[test]
#[ignore = "release measurement"]
fn delete_indexed_groups() {
    workload::isolated(&operation());
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "release measurement"]
async fn delete_mixed() {
    workload::mixed(&operation()).await;
}
