//! Concepts › Collections and indexes.

use alloc::string::String;
use alloc::vec::Vec;

use flower_sdk::{FlowerType, MutationCtx, QueryCtx, Result, collection, mutation, query};

// ANCHOR: types
/// A project. Wire names are the Rust field names.
#[derive(FlowerType, Clone, Debug, PartialEq)]
pub struct Project {
    pub name: String,
}

/// The wire values of this string enum are `"Low"`, `"Normal"` and `"High"`.
#[derive(FlowerType, Clone, Copy, Debug, PartialEq)]
pub enum Priority {
    Low,
    Normal,
    High,
}

#[derive(FlowerType, Clone, Debug, PartialEq)]
pub struct Task {
    pub project: String,
    pub owner: String,
    pub title: String,
    pub priority: Priority,
    /// Due time, epoch milliseconds.
    pub due: u64,
    /// `null` is a visible value: the member must be present.
    pub notes: Option<String>,
    /// Absent members decode as `Vec::new()`.
    #[flower(default)]
    pub tags: Vec<String>,
}
// ANCHOR_END: types

// ANCHOR: collections
#[collection(name = "projects", key = String, value = Project)]
pub struct Projects;

#[collection(
    name = "tasks",
    key = String,
    value = Task,
    index(name = "by_owner_due", fields(owner, due), types(String, u64)),
    // A field reference needs an index whose fields start with its own.
    index(name = "by_project", fields(project), types(String)),
    reference(target = Projects, fields(project), on_delete = cascade),
)]
pub struct Tasks;
// ANCHOR_END: collections

// ANCHOR: read-write
#[mutation]
pub fn rename_task(ctx: &mut MutationCtx<'_, '_>, id: String, title: String) -> Result<bool> {
    let Some(mut task) = Tasks::get(ctx, &id)? else {
        return Ok(false);
    };
    task.title = title;
    Tasks::set(ctx, &id, &task)?;
    Ok(true)
}
// ANCHOR_END: read-write

// ANCHOR: range
#[derive(FlowerType, Clone, Debug, PartialEq)]
pub struct DuePage {
    pub titles: Vec<String>,
    /// Pass back as `after` for the next page; `null` after the last.
    pub next: Option<String>,
}

#[query]
pub fn due_between(
    ctx: &mut QueryCtx<'_, '_>,
    owner: String,
    since: u64,
    until: u64,
    after: Option<String>,
) -> Result<DuePage> {
    let mut range = Tasks::BY_OWNER_DUE.prefix((owner,)).gte(&since).lt(&until);
    if let Some(cursor) = &after {
        range = range.after(cursor);
    }
    let page = range.page(ctx, 50)?;
    Ok(DuePage {
        titles: page.rows.into_iter().map(|row| row.value.title).collect(),
        next: page.cursor,
    })
}
// ANCHOR_END: range

// ANCHOR: scan
#[query]
pub fn project_names(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<String>> {
    let mut names = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let page = Projects::page(ctx, 100, after.as_deref())?;
        names.extend(page.rows.into_iter().map(|row| row.value.name));
        match page.cursor {
            Some(cursor) => after = Some(cursor),
            None => return Ok(names),
        }
    }
}
// ANCHOR_END: scan

// ANCHOR: reassign-project
#[derive(FlowerType)]
pub struct Reassign {
    pub project: String,
    pub new_owner: String,
}

pub static REASSIGN: flower_sdk::SqlWrite<Reassign> = flower_sdk::SqlWrite::new(
    "tasks.reassign",
    "UPDATE tasks SET owner = :new_owner WHERE project = :project",
    flower_sdk::SqlBudget::new(256, 1_048_576, 1_000_000),
    128,
);

#[mutation(http)]
pub fn reassign_tasks(
    ctx: &mut MutationCtx<'_, '_>,
    project: String,
    new_owner: String,
) -> Result<u32> {
    REASSIGN.run(ctx, &Reassign { project, new_owner })
}
// ANCHOR_END: reassign-project

// ANCHOR: remove-project-tasks
#[derive(FlowerType)]
pub struct ProjectFilter {
    pub project: String,
}

pub static REMOVE: flower_sdk::SqlWrite<ProjectFilter> = flower_sdk::SqlWrite::new(
    "tasks.remove",
    "DELETE FROM tasks WHERE project = :project",
    flower_sdk::SqlBudget::new(256, 1_048_576, 1_000_000),
    128,
);

#[mutation(http)]
pub fn remove_tasks(ctx: &mut MutationCtx<'_, '_>, project: String) -> Result<u32> {
    REMOVE.run(ctx, &ProjectFilter { project })
}
// ANCHOR_END: remove-project-tasks

#[mutation(http)]
pub fn put_project(ctx: &mut MutationCtx<'_, '_>, id: String, project: Project) -> Result<()> {
    Projects::set(ctx, &id, &project)
}

#[mutation(http)]
pub fn put_task(ctx: &mut MutationCtx<'_, '_>, id: String, task: Task) -> Result<()> {
    Tasks::set(ctx, &id, &task)
}

#[query]
pub fn explain_reassign(ctx: &mut QueryCtx<'_, '_>) -> Result<flower_sdk::Value> {
    REASSIGN.explain(ctx)
}

pub static APP: flower_sdk::App = flower_sdk::App::new(&[
    &Projects,
    &Tasks,
    &RENAME_TASK,
    &DUE_BETWEEN,
    &PROJECT_NAMES,
    &PUT_PROJECT,
    &PUT_TASK,
    &REASSIGN,
    &REASSIGN_TASKS,
    &EXPLAIN_REASSIGN,
    &REMOVE,
    &REMOVE_TASKS,
]);
