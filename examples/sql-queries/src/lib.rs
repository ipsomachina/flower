//! A named SQL plan is a component; an ordinary query chooses its public API.
extern crate alloc;

#[flower_sdk::application]
mod shop {

    use alloc::{string::String, vec::Vec};
    use flower_sdk::{SqlBudget, SqlEndpoint, SqlQuery, Value, prelude::*, typed::DecimalI64};

    #[derive(FlowerType)]
    pub struct Project {
        pub name: Omittable<String>,
        pub owner: String,
        pub shared: bool,
        pub show_name: bool,
    }

    fn owner_writes() -> flower_sdk::access::Policy {
        use flower_sdk::access::{Operand, Policy};
        let owns_row = Operand::row(&["owner"]).eq(Operand::subject());
        let owns_next = Operand::next(&["owner"]).eq(Operand::subject());
        Policy::new()
            .insert(owns_next.clone())
            .update(owns_row.clone().and(owns_next))
            .delete(owns_row)
    }

    fn task_access() -> flower_sdk::access::Policy {
        owner_writes().read(flower_sdk::access::Rule::allow())
    }

    fn project_access() -> flower_sdk::access::Policy {
        use flower_sdk::access::{FieldAccess, Operand, Rule};
        let owner = Operand::row(&["owner"]).eq(Operand::subject());
        owner_writes()
            .read(
                owner
                    .clone()
                    .or(Operand::row(&["shared"]).eq(Operand::literal(true))),
            )
            .field(
                "name",
                FieldAccess::new()
                    .read(owner.or(Operand::row(&["show_name"]).eq(Operand::literal(true))))
                    .write(Rule::allow()),
            )
    }

    #[collection(name = "projects", key = String, value = Project, access = project_access)]
    pub struct Projects;

    #[derive(FlowerType)]
    pub struct Task {
        pub title: String,
        pub owner: String,
        pub project: Option<String>,
    }

    #[collection(name = "tasks", key = String, value = Task, access = task_access,
        index(name = "by_owner", fields(owner), types(String)),
        index(name = "by_project", fields(project), types(String)),
        reference(target = Projects, fields(project), on_delete = cascade))]
    pub struct Tasks;

    // ANCHOR: project-tasks
    const TASK_BUDGET: SqlBudget = SqlBudget::new(1_000, 1_048_576, 1_000_000);

    #[derive(FlowerType)]
    pub struct TaskFilter {
        pub owner: String,
        pub limit: u32,
    }

    #[derive(FlowerType)]
    pub struct ProjectTask {
        pub task_title: String,
        pub project_name: Omittable<String>,
    }

    #[component]
    static PROJECT_TASKS_PLAN: SqlQuery<TaskFilter, ProjectTask> = SqlQuery::new(
        "tasks.with_project",
        "SELECT t.title AS task_title, p.name AS project_name
         FROM tasks AS t INNER JOIN projects AS p ON t.project = p._key
         WHERE t.owner = :owner ORDER BY t._key ASC LIMIT :limit",
        TASK_BUDGET,
    )
    .require_index();

    #[query(http)]
    pub fn project_tasks(
        ctx: &mut QueryCtx<'_, '_>,
        owner: String,
        limit: u32,
    ) -> Result<Vec<ProjectTask>> {
        PROJECT_TASKS_PLAN.run(ctx, &TaskFilter { owner, limit })
    }

    // ANCHOR_END: project-tasks

    // ANCHOR: all-project-tasks
    #[derive(FlowerType)]
    pub struct OptionalProjectTask {
        pub task_title: String,
        pub project_name: Omittable<Option<String>>,
    }

    #[component]
    static ALL_PROJECT_TASKS_PLAN: SqlQuery<TaskFilter, OptionalProjectTask> = SqlQuery::new(
        "tasks.with_optional_project",
        "SELECT t.title AS task_title, p.name AS project_name
         FROM tasks AS t LEFT JOIN projects AS p ON t.project = p._key
         WHERE t.owner = :owner ORDER BY t._key ASC LIMIT :limit",
        TASK_BUDGET,
    )
    .require_index();

    #[query(http)]
    pub fn all_project_tasks(
        ctx: &mut QueryCtx<'_, '_>,
        owner: String,
        limit: u32,
    ) -> Result<Vec<OptionalProjectTask>> {
        ALL_PROJECT_TASKS_PLAN.run(ctx, &TaskFilter { owner, limit })
    }
    // ANCHOR_END: all-project-tasks

    /// Reference implementation for checking both plans under the caller's policies.
    #[query]
    pub fn reference_project_tasks(
        ctx: &mut QueryCtx<'_, '_>,
        owner: String,
        limit: u32,
        keep_unmatched: bool,
    ) -> Result<Vec<OptionalProjectTask>> {
        use alloc::collections::{BTreeMap, btree_map::Entry};
        let mut parents: BTreeMap<String, Option<Project>> = BTreeMap::new();
        if !(1..=10_000).contains(&limit) {
            return Err(fail(
                flower_sdk::error::codes::SQL_INVALID,
                "LIMIT must be an integer between 1 and 10000",
            ));
        }
        let mut result = Vec::new();
        let mut cursor: Option<String> = None;
        let mut candidates = 0;
        loop {
            let mut range = Tasks::BY_OWNER.prefix((owner.clone(),));
            if let Some(after) = &cursor {
                range = range.after(after);
            }
            let page = range.page(ctx, 100)?;
            for row in page.rows {
                candidates += 1;
                if candidates > TASK_BUDGET.candidates {
                    return Err(fail(
                        flower_sdk::error::codes::SQL_BUDGET,
                        "too many candidate tasks",
                    ));
                }
                let task = row.value;
                let parent = match task.project {
                    Some(id) => match parents.entry(id) {
                        Entry::Occupied(entry) => entry.into_mut().as_ref(),
                        Entry::Vacant(entry) => {
                            let parent = Projects::get(ctx, entry.key())?;
                            entry.insert(parent).as_ref()
                        }
                    },
                    None => None,
                };
                let project_name = match parent.map(|p| &p.name) {
                    Some(Omittable::Present(name)) => Omittable::Present(Some(name.clone())),
                    Some(Omittable::Missing) => Omittable::Missing,
                    None if keep_unmatched => Omittable::Present(None),
                    None => continue,
                };
                result.push((
                    row.key,
                    OptionalProjectTask {
                        task_title: task.title,
                        project_name,
                    },
                ));
            }
            cursor = page.cursor;
            if cursor.is_none() {
                break;
            }
        }
        // The index breaks ties using encoded key bytes. SQL orders decoded strings.
        result.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        Ok(result
            .into_iter()
            .take(limit as usize)
            .map(|(_, row)| row)
            .collect())
    }

    #[mutation(http)]
    pub fn put_project(ctx: &mut MutationCtx<'_, '_>, id: String, project: Project) -> Result<()> {
        Projects::set(ctx, &id, &project)
    }

    #[mutation(http)]
    pub fn put_task(ctx: &mut MutationCtx<'_, '_>, id: String, task: Task) -> Result<()> {
        Tasks::set(ctx, &id, &task)
    }

    #[derive(FlowerType)]
    pub struct Order {
        pub owner: String,
        pub status: String,
        pub total: DecimalI64,
    }

    #[collection(name = "orders", key = String, value = Order,
             index(name = "by_owner_status", fields(owner, status)))]
    pub struct Orders;

    // One capability enables many request-time statements over this collection.
    #[component]
    static SQL_ENDPOINT: SqlEndpoint = SqlEndpoint::new(
        "orders.sql",
        &[Orders::NAME],
        SqlBudget::scan(1_000, 1_048_576, 1_000_000),
    );

    #[query(http)]
    pub fn sql(ctx: &mut QueryCtx<'_, '_>, statement: String, params: Value) -> Result<Vec<Value>> {
        SQL_ENDPOINT.run(ctx, &statement, &params)
    }

    #[query(http)]
    pub fn sql_explain(
        ctx: &mut QueryCtx<'_, '_>,
        statement: String,
        params: Value,
    ) -> Result<Value> {
        SQL_ENDPOINT.explain(ctx, &statement, &params)
    }

    #[derive(FlowerType)]
    pub struct OpenOrder {
        pub id: String,
        pub total: DecimalI64,
    }

    #[derive(FlowerType)]
    pub struct OpenOrdersParams {
        pub owner: String,
        pub min_total: DecimalI64,
        pub limit: u32,
    }

    #[component]
    static OPEN_ORDERS_PLAN: SqlQuery<OpenOrdersParams, OpenOrder> = SqlQuery::new(
        "orders.open",
        "SELECT _key AS id, total FROM orders
     WHERE owner = :owner AND status = 'open' AND total >= :min_total
     ORDER BY total DESC, _key ASC LIMIT :limit",
        SqlBudget::scan(1_000, 1_048_576, 1_000_000),
    )
    .require_index();

    #[query(http)]
    pub fn open_orders(
        ctx: &mut QueryCtx<'_, '_>,
        owner: String,
        min_total: DecimalI64,
        limit: u32,
    ) -> Result<Vec<OpenOrder>> {
        OPEN_ORDERS_PLAN.run(
            ctx,
            &OpenOrdersParams {
                owner,
                min_total,
                limit,
            },
        )
    }

    #[query]
    pub fn explain_open_orders(ctx: &mut QueryCtx<'_, '_>) -> Result<Value> {
        OPEN_ORDERS_PLAN.explain(ctx)
    }

    #[mutation(http)]
    pub fn put_order(ctx: &mut MutationCtx<'_, '_>, id: String, order: Order) -> Result<()> {
        Orders::set(ctx, &id, &order)
    }
}
flower_sdk::export!(shop::APP);
