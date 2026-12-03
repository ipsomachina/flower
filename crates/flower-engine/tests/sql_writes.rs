//! Named write plans through the host boundary, including callers that submit
//! operation bytes themselves. These tests inspect committed rows as an admin.
extern crate alloc;

use flower_engine::{
    engine::{CallOptions, Engine, MutationOptions},
    runtime::NativeRuntime,
    storage::GroupStore,
};
use flower_sdk::{FlowerType, Principal, Value, error::codes};

mod app {
    use flower_sdk::{
        HostOp, MethodCtx, ReadCtx, SqlBudget, SqlWrite, Value,
        access::{FieldAccess, Operand, Policy, Rule},
        prelude::*,
    };

    #[derive(FlowerType)]
    pub struct Task {
        pub project: String,
        pub owner: String,
        pub locked: bool,
        pub visible: bool,
        pub secret: String,
        pub score: f64,
    }

    fn access() -> Policy {
        let admin = Operand::subject().eq(Operand::literal("admin"));
        let unlocked = Operand::row(&["locked"]).eq(Operand::literal(false));
        Policy::new()
            .read(
                admin
                    .clone()
                    .or(Operand::row(&["visible"]).eq(Operand::literal(true))),
            )
            .insert(Rule::allow())
            .update(admin.clone().or(unlocked.clone()))
            .delete(admin.clone().or(unlocked))
            .field(
                "secret",
                FieldAccess::new().read(admin.clone()).write(admin.clone()),
            )
            .field("score", FieldAccess::new().read(admin.clone()).write(admin))
    }

    #[collection(name = "tasks", key = String, value = Task, access = access,
        index(name = "by_project", fields(project)),
        index(name = "by_secret", fields(secret)))]
    pub struct Tasks;
    #[collection(name = "markers", key = String, value = String)]
    pub struct Markers;

    #[derive(FlowerType)]
    pub struct Group {
        pub project: Option<String>,
    }
    #[derive(FlowerType)]
    pub struct Id {
        pub id: String,
    }

    const BUDGET: SqlBudget = SqlBudget::scan(4, 100_000, 100_000);
    const MOVE: &str = "UPDATE tasks SET owner = 'new', project = 'dest' WHERE project = :project";
    pub static GROUP: SqlWrite<Group> = SqlWrite::new("move", MOVE, BUDGET, 4);
    pub static SMALL: SqlWrite<Group> = SqlWrite::new("two", MOVE, BUDGET, 2);
    pub static BYTES: SqlWrite<Group> =
        SqlWrite::new("bytes", MOVE, SqlBudget::scan(4, 512, 100_000), 4);
    pub static WORK: SqlWrite<Group> =
        SqlWrite::new("work", MOVE, SqlBudget::scan(4, 100_000, 128), 4);
    pub static POINT: SqlWrite<Id> = SqlWrite::new(
        "one",
        "UPDATE tasks SET owner = 'new' WHERE _key = :id",
        BUDGET,
        1,
    );
    pub static SECRET: SqlWrite<Id> = SqlWrite::new(
        "target_secret",
        "UPDATE tasks SET secret = 'kept' WHERE _key = :id",
        BUDGET,
        1,
    );
    pub static HIDDEN: SqlWrite<()> = SqlWrite::new(
        "hidden_filter",
        "UPDATE tasks SET owner = 'hidden' WHERE secret = 'kept'",
        BUDGET,
        4,
    );

    pub static REMOVE: SqlWrite<Group> = SqlWrite::new(
        "remove",
        "DELETE FROM tasks WHERE project = :project",
        BUDGET,
        2,
    );
    pub static REMOVE_ONE: SqlWrite<Id> = SqlWrite::new(
        "remove_one",
        "DELETE FROM tasks WHERE _key = :id",
        BUDGET,
        1,
    );
    pub static REMOVE_SECRET: SqlWrite<()> = SqlWrite::new(
        "remove_secret",
        "DELETE FROM tasks WHERE secret = 'kept'",
        BUDGET,
        4,
    );

    #[mutation]
    pub fn put(ctx: &mut MutationCtx<'_, '_>, id: String, task: Task) -> Result<()> {
        Tasks::set(ctx, &id, &task)
    }
    #[query]
    pub fn inspect(ctx: &mut QueryCtx<'_, '_>, id: String) -> Result<Option<Task>> {
        Tasks::get(ctx, &id)
    }
    #[query]
    pub fn edit(
        ctx: &mut QueryCtx<'_, '_>,
        id: String,
    ) -> Result<Option<flower_sdk::Versioned<Task>>> {
        Tasks::get_versioned(ctx, &id)
    }
    #[query]
    pub fn marker(ctx: &mut QueryCtx<'_, '_>, id: String) -> Result<Option<String>> {
        Markers::get(ctx, &id)
    }
    #[mutation]
    pub fn exec(ctx: &mut MutationCtx<'_, '_>, plan: String, params: Value) -> Result<Value> {
        ctx.host_op(
            HostOp::SqlWrite,
            Value::Array(vec![Value::from(plan), params, Value::Bool(false)]),
        )
    }
    #[query]
    pub fn op_from_query(ctx: &mut QueryCtx<'_, '_>, explain: bool) -> Result<Value> {
        ctx.host_op(
            HostOp::SqlWrite,
            Value::Array(vec![
                Value::from("move"),
                Group {
                    project: Some("p".into()),
                }
                .encode()?,
                Value::Bool(explain),
            ]),
        )
    }
    #[derived]
    pub fn op_from_derived(ctx: &mut DerivedCtx<'_, '_>) -> Result<Value> {
        ctx.host_op(
            HostOp::SqlWrite,
            Value::Array(vec![
                Value::from("move"),
                Group {
                    project: Some("p".into()),
                }
                .encode()?,
                Value::Bool(false),
            ]),
        )
    }
    #[mutation]
    pub fn nested_derived(ctx: &mut MutationCtx<'_, '_>) -> Result<Value> {
        ctx.get_derived("", "op_from_derived", &Value::Object(Default::default()))
    }
    #[mutation]
    pub fn nested_query(ctx: &mut MutationCtx<'_, '_>) -> Result<Value> {
        ctx.call(
            "",
            "op_from_query",
            &OpFromQueryArgs { explain: false }.encode()?,
        )
    }
    #[mutation]
    pub fn prior(ctx: &mut MutationCtx<'_, '_>, id: String, task: Task) -> Result<u32> {
        Tasks::set(ctx, &id, &task)?;
        GROUP.run(
            ctx,
            &Group {
                project: Some("p".into()),
            },
        )
    }
    #[mutation]
    pub fn caught(ctx: &mut MutationCtx<'_, '_>, guard: String) -> Result<String> {
        catch_group(ctx, guard, &GROUP)
    }

    #[mutation]
    pub fn caught_remove(ctx: &mut MutationCtx<'_, '_>, guard: String) -> Result<String> {
        catch_group(ctx, guard, &REMOVE)
    }

    #[mutation(timeout = "120ms")]
    pub fn caught_index_budget(ctx: &mut MutationCtx<'_, '_>) -> Result<String> {
        catch_group(ctx, "outer".into(), &REMOVE)
    }

    fn catch_group(
        ctx: &mut MutationCtx<'_, '_>,
        guard: String,
        plan: &SqlWrite<Group>,
    ) -> Result<String> {
        Markers::set(ctx, &"before".into(), &guard)?;
        let result = plan.run(
            ctx,
            &Group {
                project: Some("p".into()),
            },
        );
        Markers::set(ctx, &"after".into(), &guard)?;
        Ok(match result {
            Ok(count) => count.to_string(),
            Err(failure) => failure.code,
        })
    }

    #[mutation]
    pub fn repeat_failures(ctx: &mut MutationCtx<'_, '_>) -> Result<()> {
        Markers::set(ctx, &"before".into(), &"outer".into())?;
        for _ in 0..64 {
            let _ = GROUP.run(
                ctx,
                &Group {
                    project: Some("p".into()),
                },
            );
        }
        Ok(())
    }

    pub static APP: App = App::new(&[
        &Tasks,
        &Markers,
        &GROUP,
        &SMALL,
        &BYTES,
        &WORK,
        &POINT,
        &SECRET,
        &HIDDEN,
        &PUT,
        &INSPECT,
        &EDIT,
        &MARKER,
        &EXEC,
        &OP_FROM_QUERY,
        &OP_FROM_DERIVED,
        &NESTED_DERIVED,
        &NESTED_QUERY,
        &PRIOR,
        &CAUGHT,
        &REPEAT_FAILURES,
        &REMOVE,
        &REMOVE_ONE,
        &REMOVE_SECRET,
        &CAUGHT_REMOVE,
        &CAUGHT_INDEX_BUDGET,
    ]);
}

struct Fixture {
    engine: Engine,
    path: std::path::PathBuf,
}

fn who(subject: &str) -> CallOptions {
    CallOptions {
        principal: Some(Principal::new(subject.into(), None, None).unwrap()),
        ..Default::default()
    }
}

fn group(project: Option<&str>) -> Value {
    app::Group {
        project: project.map(str::to_string),
    }
    .encode()
    .unwrap()
}

fn id(key: &str) -> Value {
    app::Id { id: key.into() }.encode().unwrap()
}

fn task(id: &str, project: &str, visible: bool, locked: bool) -> Value {
    app::PutArgs {
        id: id.into(),
        task: app::Task {
            project: project.into(),
            owner: "old".into(),
            secret: "kept".into(),
            score: -6.07390997770255e-56,
            visible,
            locked,
        },
    }
    .encode()
    .unwrap()
}

impl Fixture {
    fn new(name: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("flower-sql-write-{name}-{}", std::process::id()));
        let mut engine = Engine::new(GroupStore::create(&path).unwrap());
        let runtime = NativeRuntime::new(&app::APP);
        let manifest = runtime.manifest().unwrap();
        engine
            .deploy(b"db", "tasks", [83; 32], b"", &manifest, Box::new(runtime))
            .unwrap();
        Self { engine, path }
    }
    fn mutate(&mut self, subject: &str, name: &str, args: Value) -> flower_sdk::Result<Value> {
        self.engine.invoke_mutation(
            b"db",
            "tasks",
            name,
            &args,
            &MutationOptions {
                call: who(subject),
                ..Default::default()
            },
        )
    }
    fn exec(&mut self, plan: &str, params: Value) -> flower_sdk::Result<Value> {
        self.mutate(
            "writer",
            "exec",
            app::ExecArgs {
                plan: plan.into(),
                params,
            }
            .encode()
            .unwrap(),
        )
    }
    fn put(&mut self, key: &str, project: &str, visible: bool, locked: bool) {
        self.mutate("admin", "put", task(key, project, visible, locked))
            .unwrap();
    }
    fn redeploy_tasks(
        &mut self,
        change: impl FnOnce(&mut std::collections::BTreeMap<String, Value>),
    ) {
        let rt = NativeRuntime::new(&app::APP);
        let mut manifest = rt.manifest().unwrap();
        let Value::Object(root) = &mut manifest else {
            unreachable!()
        };
        let Some(Value::Array(collections)) = root.get_mut("collections") else {
            unreachable!()
        };
        let Some(Value::Object(tasks)) = collections
            .iter_mut()
            .find(|c| c.as_object().unwrap()["name"] == Value::from("tasks"))
        else {
            unreachable!()
        };
        change(tasks);
        self.engine
            .deploy(b"db", "tasks", [95; 32], b"", &manifest, Box::new(rt))
            .unwrap();
    }
    fn read(&self, method: &str, args: Value) -> Value {
        self.engine
            .invoke_query(b"db", "tasks", method, &args, &who("admin"))
            .unwrap()
    }
    fn field(&self, key: &str, field: &str) -> Value {
        self.read("inspect", id(key)).as_object().unwrap()[field].clone()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

#[test]
fn freezes_policy_visible_targets_before_changing_the_index_and_counts_unchanged_rows() {
    let mut f = Fixture::new("snapshot");
    f.put("a", "p", true, false);
    f.put("hidden", "p", false, true);
    f.put("b", "p", true, false);
    f.put("other", "q", true, false);
    assert_eq!(f.exec("move", group(None)).unwrap(), Value::Number(0.0));
    assert_eq!(
        f.exec("move", group(Some("p"))).unwrap(),
        Value::Number(2.0)
    );
    assert_eq!(
        f.exec("move", group(Some("p"))).unwrap(),
        Value::Number(0.0)
    );
    assert_eq!(
        f.exec("move", group(Some("dest"))).unwrap(),
        Value::Number(2.0)
    );
    assert_eq!(f.exec("one", id("a")).unwrap(), Value::Number(1.0));
    assert_eq!(f.exec("one", id("missing")).unwrap(), Value::Number(0.0));
    assert_eq!(f.exec("one", id("hidden")).unwrap(), Value::Number(0.0));
    assert_eq!(
        f.exec("hidden_filter", Value::Null).unwrap(),
        Value::Number(0.0)
    );
    assert_eq!(
        f.exec("target_secret", id("a")).unwrap_err().code,
        codes::ACCESS_DENIED
    );
    for key in ["a", "b"] {
        assert_eq!(f.field(key, "owner"), Value::from("new"));
        assert_eq!(f.field(key, "secret"), Value::from("kept"));
    }
    for key in ["hidden", "other"] {
        assert_eq!(f.field(key, "owner"), Value::from("old"));
    }
}

#[test]
fn denial_after_the_first_target_rolls_back_only_the_statement() {
    let mut f = Fixture::new("rollback");
    f.put("a", "p", true, false);
    f.put("z", "p", true, true);
    let args = app::CaughtArgs {
        guard: "outside".into(),
    }
    .encode()
    .unwrap();
    assert_eq!(
        f.mutate("writer", "caught", args).unwrap(),
        Value::from(codes::ACCESS_DENIED)
    );
    for key in ["a", "z"] {
        assert_eq!(f.field(key, "project"), Value::from("p"));
    }
    for key in ["before", "after"] {
        assert_eq!(f.read("marker", id(key)), Value::from("outside"));
    }
    // Check both the old and new index buckets after rollback.
    assert_eq!(
        f.exec("move", group(Some("dest"))).unwrap(),
        Value::Number(0.0)
    );
    assert_eq!(
        f.exec("move", group(Some("p"))).unwrap_err().code,
        codes::ACCESS_DENIED
    );
}

#[test]
fn indexed_update_revalidates_visible_legacy_keys_under_the_active_schema() {
    let mut f = Fixture::new("legacy-key");
    f.put("a", "p", true, false);
    f.put("z-long", "p", true, false);
    f.put("hidden-long", "private", false, false);
    f.redeploy_tasks(|tasks| {
        tasks.insert(
            "key".into(),
            flower_sdk::schema::v::string()
                .max(1)
                .build()
                .to_value()
                .unwrap(),
        );
    });
    assert_eq!(
        f.exec("move", group(Some("private"))).unwrap(),
        Value::Number(0.0)
    );
    let ordinary = f
        .mutate("writer", "put", task("z-long", "p", true, false))
        .unwrap_err();
    assert_eq!(ordinary.code, codes::SCHEMA_MISMATCH);
    let args = app::CaughtArgs {
        guard: "survives".into(),
    }
    .encode()
    .unwrap();
    assert_eq!(
        f.mutate("writer", "caught", args).unwrap(),
        Value::from(codes::SCHEMA_MISMATCH)
    );
    for name in ["a", "z-long"] {
        assert_eq!(f.field(name, "project"), Value::from("p"));
    }
    for name in ["before", "after"] {
        assert_eq!(f.read("marker", id(name)), Value::from("survives"));
    }
    assert_eq!(
        f.exec("remove", group(Some("p"))).unwrap(),
        Value::Number(2.0)
    );
}

#[test]
fn update_checks_active_patterns_on_stored_keys_and_retained_fields() {
    use flower_sdk::schema::v;
    let mut f = Fixture::new("legacy-pattern");
    f.put("a", "p", true, false);
    f.put("long", "q", true, false);
    let mut stale = task("b", "p", true, false);
    let Value::Object(args) = &mut stale else {
        unreachable!()
    };
    let Some(Value::Object(row)) = args.get_mut("task") else {
        unreachable!()
    };
    row.insert("secret".into(), Value::from("stale"));
    f.mutate("admin", "put", stale).unwrap();
    f.redeploy_tasks(|tasks| {
        tasks.insert(
            "key".into(),
            v::string().pattern("^[ab]$").build().to_value().unwrap(),
        );
        let Some(Value::Object(value)) = tasks.get_mut("value") else {
            unreachable!()
        };
        let Some(Value::Array(fields)) = value.get_mut("fields") else {
            unreachable!()
        };
        let Some(Value::Object(secret)) = fields
            .iter_mut()
            .find(|field| field.as_object().unwrap()["name"] == Value::from("secret"))
        else {
            unreachable!()
        };
        secret.insert(
            "schema".into(),
            v::string().pattern("^kept$").build().to_value().unwrap(),
        );
    });
    assert_eq!(
        f.exec("one", id("long")).unwrap_err().code,
        codes::SCHEMA_MISMATCH
    );
    assert_eq!(
        f.exec("move", group(Some("p"))).unwrap_err().code,
        codes::SCHEMA_MISMATCH
    );
    for key in ["a", "b"] {
        assert_eq!(f.field(key, "project"), Value::from("p"));
    }
    assert_eq!(f.exec("one", id("a")).unwrap(), Value::Number(1.0));
    assert_eq!(
        f.exec("remove_one", id("long")).unwrap(),
        Value::Number(1.0)
    );
}

#[test]
fn pending_rows_and_each_inclusive_ceiling_apply_before_publication() {
    let mut f = Fixture::new("budgets");
    f.put("a", "p", true, false);
    assert_eq!(
        f.mutate("admin", "prior", task("b", "p", true, false))
            .unwrap(),
        Value::Number(2.0)
    );
    assert_eq!(
        f.exec("two", group(Some("dest"))).unwrap(),
        Value::Number(2.0)
    );
    f.put("c", "dest", true, false);
    for restricted in ["two", "work", "bytes"] {
        assert_eq!(
            f.exec(restricted, group(Some("dest"))).unwrap_err().code,
            flower_sql::SQL_BUDGET
        );
        assert_eq!(f.field("c", "owner"), Value::from("old"));
    }
    f.put("d", "dest", false, true);
    assert_eq!(
        f.exec("move", group(Some("dest"))).unwrap(),
        Value::Number(3.0)
    );
    f.put("e", "dest", false, true);
    assert_eq!(
        f.exec("move", group(Some("dest"))).unwrap_err().code,
        flower_sql::SQL_BUDGET
    );
}

#[test]
fn query_contexts_can_only_explain_even_when_nested_inside_a_mutation() {
    let mut f = Fixture::new("contexts");
    f.put("a", "p", true, false);
    let raw = |explain| app::OpFromQueryArgs { explain }.encode().unwrap();
    assert!(f.read("op_from_query", raw(true)).as_object().is_some());
    let denied = f
        .engine
        .invoke_query(b"db", "tasks", "op_from_query", &raw(false), &who("admin"))
        .unwrap_err();
    assert_eq!(denied.code, codes::INVALID_INVOCATION);
    assert_eq!(
        f.mutate("admin", "nested_derived", Value::Object(Default::default()))
            .unwrap_err()
            .code,
        codes::INVALID_INVOCATION
    );
    assert_eq!(
        f.mutate("admin", "nested_query", Value::Object(Default::default()))
            .unwrap_err()
            .code,
        codes::INVALID_INVOCATION
    );
    assert_eq!(
        f.exec("missing", group(Some("p"))).unwrap_err().code,
        flower_sql::SQL_INVALID
    );
    assert!(f.exec("move", id("bad")).is_err());
    // The same opcode and plan name in another module must fail.
    static OTHER: flower_sdk::App = flower_sdk::App::new(&[&app::EXEC]);
    let other = NativeRuntime::new(&OTHER);
    f.engine
        .deploy(
            b"db",
            "other",
            [84; 32],
            b"",
            &other.manifest().unwrap(),
            Box::new(other),
        )
        .unwrap();
    let args = app::ExecArgs {
        plan: "move".into(),
        params: group(Some("p")),
    }
    .encode()
    .unwrap();
    assert_eq!(
        f.engine
            .invoke_mutation(b"db", "other", "exec", &args, &MutationOptions::default())
            .unwrap_err()
            .code,
        flower_sql::SQL_INVALID
    );
    assert_eq!(f.field("a", "project"), Value::from("p"));
}

#[test]
fn caught_candidate_failures_still_exhaust_shared_fuel_and_abort_outer_writes() {
    let mut f = Fixture::new("shared-fuel");
    for i in 0..5 {
        f.put(&i.to_string(), "p", true, false);
    }
    let failure = f
        .mutate(
            "writer",
            "repeat_failures",
            Value::Object(Default::default()),
        )
        .unwrap_err();
    assert_eq!(failure.code, "budget_exhausted");
    assert_eq!(f.read("marker", id("before")), Value::Null);
}

#[test]
fn index_rendering_stops_at_the_statement_ceiling_before_exhausting_outer_fuel() {
    let mut f = Fixture::new("index-render-ceiling");
    let Value::Object(mut args) = task("a", "p", true, false) else {
        unreachable!()
    };
    let Some(Value::Object(row)) = args.get_mut("task") else {
        unreachable!()
    };
    // The escaped old by_secret component occupies 72,002 bytes. Reading the
    // row and staging its deletion leave under 16 KiB of the 100,000 budget.
    row.insert("secret".into(), Value::from("\0".repeat(12_000)));
    f.mutate("admin", "put", Value::Object(args)).unwrap();
    assert_eq!(
        f.mutate(
            "writer",
            "caught_index_budget",
            Value::Object(Default::default())
        )
        .unwrap(),
        Value::from(flower_sql::SQL_BUDGET)
    );
    assert_eq!(f.field("a", "project"), Value::from("p"));
    for key in ["before", "after"] {
        assert_eq!(f.read("marker", id(key)), Value::from("outer"));
    }
}

#[test]
fn replicated_effect_bound_accepts_exact_size_and_rejects_one_byte_over() {
    use flower_engine::{engine::PrepareOutcome, patch};
    // Set the process-wide effect ceiling in a child test process.
    const CHILD: &str = "FLOWER_TEST_SQL_WRITE_EFFECTS";
    let name = "replicated_effect_bound_accepts_exact_size_and_rejects_one_byte_over";
    if std::env::var_os(CHILD).is_none() {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", name])
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert!(child.success());
        return;
    }
    let mut f = Fixture::new("effects");
    f.put("a", "p", true, false);
    let args = app::ExecArgs {
        plan: "one".into(),
        params: id("a"),
    }
    .encode()
    .unwrap();
    let mut prepare = || {
        f.engine.prepare_mutation(
            b"db",
            "tasks",
            "exec",
            &args,
            &MutationOptions {
                call: who("writer"),
                ..Default::default()
            },
        )
    };
    let PrepareOutcome::Patch(first) = prepare().unwrap() else {
        panic!("expected prepared patch")
    };
    assert_eq!(first.outcome.unwrap(), Value::Number(1.0));
    patch::set_max_transaction_bytes(first.patch.len());
    let PrepareOutcome::Patch(exact) = prepare().unwrap() else {
        panic!("expected prepared patch")
    };
    assert_eq!(exact.patch, first.patch);
    patch::set_max_transaction_bytes(first.patch.len() - 1);
    assert_eq!(prepare().unwrap_err().code, patch::TRANSACTION_TOO_LARGE);
    assert_eq!(f.field("a", "owner"), Value::from("old"));
}

impl Fixture {
    // Prepare speculatively, stage a concurrent commit on the same writer,
    // check the rejected certificate, then reprepare against the advanced view.
    fn reprepare_after(
        &mut self,
        method: &str,
        args: Value,
        earlier: Value,
        before: Value,
        after: Value,
        table: flower_engine::storage::SnapshotTable,
    ) {
        use flower_engine::{
            batch::BatchItem,
            engine::PrepareOutcome,
            speculation::{PrepareMutation, Verdict},
        };
        let options = MutationOptions {
            call: who("writer"),
            ..Default::default()
        };
        let spec = self.engine.speculation(Default::default(), None);
        let mut reader = spec.speculator();
        let PrepareOutcome::Patch(initial) = reader
            .prepare_mutation(b"db", "tasks", method, &args, &options)
            .unwrap()
        else {
            panic!("expected prepared patch")
        };
        assert_eq!(initial.outcome.unwrap(), before);
        let cert = reader.certificate();
        drop(spec);
        let staged = self.engine.store().begin_scratch().unwrap();
        staged.log_writes();
        let PrepareOutcome::Patch(write) = self
            .engine
            .prepare_mutation(
                b"db",
                "tasks",
                "put",
                &earlier,
                &MutationOptions {
                    call: who("admin"),
                    ..Default::default()
                },
            )
            .unwrap()
        else {
            panic!("expected prepared patch")
        };
        self.engine
            .commit_batch(
                &staged,
                &[BatchItem::Patch {
                    db: b"db".to_vec(),
                    patch: write.patch,
                }],
                1 << 40,
                1000,
            )
            .unwrap();
        let verdict = staged.logged(0, |writes| cert.verdict(writes));
        assert!(
            matches!(&verdict, Verdict::Conflicts(rows) if rows.iter().any(|(t, _)| *t == table)),
            "{verdict:?}"
        );
        let PrepareOutcome::Patch(fresh) = self
            .engine
            .on_staged(&staged, |engine| {
                PrepareMutation::prepare_mutation(engine, b"db", "tasks", method, &args, &options)
            })
            .unwrap()
        else {
            panic!("expected prepared patch")
        };
        assert_eq!(fresh.outcome.unwrap(), after);
    }
}

#[test]
fn empty_selections_and_caught_rollbacks_observe_concurrent_writes() {
    use flower_engine::storage::SnapshotTable;
    let mut f = Fixture::new("conflicts");
    let run = |plan: &str, params| {
        app::ExecArgs {
            plan: plan.into(),
            params,
        }
        .encode()
        .unwrap()
    };
    f.reprepare_after(
        "exec",
        run("one", id("a")),
        task("a", "p", true, false),
        Value::Number(0.0),
        Value::Number(1.0),
        SnapshotTable::Records,
    );
    f.put("a", "q", true, false);
    f.reprepare_after(
        "exec",
        run("move", group(Some("p"))),
        task("a", "p", true, false),
        Value::Number(0.0),
        Value::Number(1.0),
        SnapshotTable::IndexEntries,
    );
    f.put("a", "p", true, false);
    f.put("z", "p", true, true);
    let args = app::CaughtArgs {
        guard: "outside".into(),
    }
    .encode()
    .unwrap();
    f.reprepare_after(
        "caught",
        args,
        task("z", "p", true, false),
        Value::from(codes::ACCESS_DENIED),
        Value::from("2"),
        SnapshotTable::Records,
    );
}

#[test]
fn updating_another_field_preserves_an_unreadable_numeric_field_byte_for_byte() {
    let mut f = Fixture::new("hidden-float");
    f.put("a", "p", true, false);
    let read = |f: &Fixture| {
        let snapshot = f.engine.snapshot().unwrap();
        let collection = snapshot.intern_id(b"db", b"tasks\0tasks").unwrap().unwrap();
        let row = snapshot
            .get_record(b"db", collection, br#""a""#)
            .unwrap()
            .unwrap();
        let fields: std::collections::BTreeMap<String, &serde_json::value::RawValue> =
            serde_json::from_slice(&row).unwrap();
        fields["score"].get().to_owned()
    };
    let wire = read(&f);
    let before = f.field("a", "score");
    assert_eq!(f.exec("one", id("a")).unwrap(), Value::Number(1.0));
    assert_eq!(read(&f), wire);
    assert_eq!(f.field("a", "score"), before);
    assert_eq!(f.field("a", "owner"), Value::from("new"));
}

#[test]
fn delete_admits_visible_rows_once_and_discards_the_whole_denied_statement() {
    let mut f = Fixture::new("delete-rights");
    f.put("a", "p", true, false);
    f.put("h", "p", false, true);
    f.put("z", "p", true, true);
    f.put("other", "q", true, false);
    assert_eq!(
        f.exec("remove_one", id("absent")).unwrap(),
        Value::Number(0.0)
    );
    assert_eq!(f.exec("remove_one", id("h")).unwrap(), Value::Number(0.0));
    assert_eq!(f.exec("remove", group(None)).unwrap(), Value::Number(0.0));
    assert_eq!(
        f.exec("remove_secret", Value::Null).unwrap(),
        Value::Number(0.0)
    );
    let args = app::CaughtRemoveArgs {
        guard: "outside".into(),
    }
    .encode()
    .unwrap();
    assert_eq!(
        f.mutate("writer", "caught_remove", args).unwrap(),
        Value::from(codes::ACCESS_DENIED)
    );
    for name in ["before", "after"] {
        assert_eq!(f.read("marker", id(name)), Value::from("outside"));
    }
    for key in ["a", "h", "z"] {
        assert_eq!(f.field(key, "project"), Value::from("p"));
    }
    f.put("z", "p", true, false);
    f.put("third", "p", true, false);
    assert_eq!(
        f.exec("remove", group(Some("p"))).unwrap_err().code,
        flower_sql::SQL_BUDGET
    );
    assert_eq!(f.field("a", "project"), Value::from("p"));
    assert_eq!(
        f.exec("remove_one", id("third")).unwrap(),
        Value::Number(1.0)
    );
    assert_eq!(
        f.exec("remove", group(Some("p"))).unwrap(),
        Value::Number(2.0)
    );
    assert_eq!(
        f.exec("remove", group(Some("p"))).unwrap(),
        Value::Number(0.0)
    );
    for key in ["a", "z", "third"] {
        assert_eq!(f.read("inspect", id(key)), Value::Null);
    }
    assert_eq!(f.field("h", "project"), Value::from("p"));
    assert_eq!(f.field("other", "project"), Value::from("q"));
}

#[test]
fn delete_reprepares_when_a_record_enters_or_leaves_its_index_group() {
    use flower_engine::storage::SnapshotTable;
    let mut f = Fixture::new("delete-conflicts");
    let run = || {
        app::ExecArgs {
            plan: "remove".into(),
            params: group(Some("p")),
        }
        .encode()
        .unwrap()
    };
    f.put("a", "q", true, false);
    f.reprepare_after(
        "exec",
        run(),
        task("a", "p", true, false),
        Value::Number(0.0),
        Value::Number(1.0),
        SnapshotTable::IndexEntries,
    );
    f.put("a", "p", true, false);
    f.reprepare_after(
        "exec",
        run(),
        task("a", "q", true, false),
        Value::Number(1.0),
        Value::Number(0.0),
        SnapshotTable::IndexEntries,
    );
}

mod legacy_scalar {
    use super::{Fixture, app, id};
    use flower_engine::{engine::Engine, runtime::NativeRuntime, storage::GroupStore};
    use flower_sdk::{Value, error::codes, prelude::*};

    #[collection(name = "tasks", key = String, value = String)]
    pub struct OldTasks;

    #[collection(name = "tasks", key = String, value = app::Task)]
    pub struct CurrentTasks;

    #[mutation]
    pub fn seed(ctx: &mut MutationCtx<'_, '_>) -> Result<()> {
        OldTasks::set(ctx, &"legacy".into(), &"original".into())
    }

    #[mutation]
    pub fn caught_point(ctx: &mut MutationCtx<'_, '_>) -> Result<String> {
        app::Markers::set(ctx, &"before".into(), &"outside".into())?;
        let result = app::POINT.run(
            ctx,
            &app::Id {
                id: "legacy".into(),
            },
        );
        app::Markers::set(ctx, &"after".into(), &"outside".into())?;
        Ok(match result {
            Err(error) => error.code,
            Ok(count) => count.to_string(),
        })
    }

    static OLD: App = App::new(&[&OldTasks, &SEED]);
    static CURRENT: App = App::new(&[
        &CurrentTasks,
        &app::Markers,
        &app::POINT,
        &app::MARKER,
        &CAUGHT_POINT,
    ]);

    fn deploy(engine: &mut Engine, app: &'static App, tag: u8) {
        let runtime = NativeRuntime::new(app);
        engine
            .deploy(
                b"db",
                "tasks",
                [tag; 32],
                b"",
                &runtime.manifest().unwrap(),
                Box::new(runtime),
            )
            .unwrap();
    }

    #[test]
    fn updating_a_stored_scalar_after_a_schema_change_is_recoverable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("group.redb");
        let mut f = Fixture {
            engine: Engine::new(GroupStore::create(&path).unwrap()),
            path,
        };
        deploy(&mut f.engine, &OLD, 1);
        let empty = || Value::Object(Default::default());
        f.mutate("admin", "seed", empty()).unwrap();

        deploy(&mut f.engine, &CURRENT, 2);
        assert_eq!(
            f.mutate("admin", "caught_point", empty()).unwrap(),
            Value::from(codes::SCHEMA_MISMATCH)
        );
        for key in ["before", "after"] {
            assert_eq!(f.read("marker", id(key)), Value::from("outside"));
        }
        let snapshot = f.engine.snapshot().unwrap();
        let collection = snapshot.intern_id(b"db", b"tasks\0tasks").unwrap().unwrap();
        assert_eq!(
            snapshot
                .get_record(b"db", collection, br#""legacy""#)
                .unwrap()
                .unwrap(),
            br#""original""#
        );
    }
}

mod encoded_update_budget {
    use super::{Fixture, app, id};
    use flower_engine::{engine::Engine, runtime::NativeRuntime, storage::GroupStore};
    use flower_sdk::{SqlBudget, SqlWrite, Value, prelude::*};

    #[derive(FlowerType)]
    pub struct WireRow {
        keep: f64,
        x: Value,
    }

    #[collection(name = "rows", key = String, value = WireRow)]
    pub struct Rows;

    #[derive(FlowerType)]
    pub struct Arg {
        x: Value,
    }

    static UPDATE: SqlWrite<Arg> = SqlWrite::new(
        "set_x",
        "UPDATE rows SET x = :x WHERE _key = 'a'",
        SqlBudget::new(1, 10_000, 10_000),
        1,
    );

    #[mutation]
    pub fn seed(ctx: &mut MutationCtx<'_, '_>) -> Result<()> {
        Rows::set(
            ctx,
            &"a".into(),
            &WireRow {
                keep: 1.0,
                x: Value::Null,
            },
        )
    }

    #[mutation]
    pub fn caught(ctx: &mut MutationCtx<'_, '_>, x: Value) -> Result<String> {
        app::Markers::set(ctx, &"before".into(), &"outer".into())?;
        let result = UPDATE.run(ctx, &Arg { x });
        app::Markers::set(ctx, &"after".into(), &"outer".into())?;
        Ok(match result {
            Ok(count) => count.to_string(),
            Err(error) => error.code,
        })
    }

    static APP: App = App::new(&[&Rows, &UPDATE, &SEED, &CAUGHT, &app::Markers, &app::MARKER]);

    #[test]
    fn exact_encoded_size_is_metered_for_both_update_renderers() {
        let original = br#"{"keep":1,"x":null}"#;
        let old_payload = WireRow {
            keep: 1.0,
            x: Value::Null,
        }
        .encode()
        .unwrap()
        .encode_binary()
        .unwrap()
        .len();
        for x in [
            Value::from("short"),
            Value::from("\0".repeat(48)),
            Value::Array(vec![Value::Number(1e-300); 4]),
        ] {
            let params = Arg { x: x.clone() }.encode().unwrap();
            let x_payload = x.encode_binary().unwrap().len();
            let post = WireRow { keep: 1.0, x }
                .encode()
                .unwrap()
                .canonical_json()
                .unwrap();
            // The input row and frozen key have a 128-byte entry charge each.
            // Staging has its own entry and must cover the encoded post-image.
            let fixed_bytes = params.encode_binary().unwrap().len()
                + (128 + 3 + original.len())
                + (128 + Value::from("a").encode_binary().unwrap().len())
                + 128;
            for (sets, keep_assignment) in [("x = :x", 0), ("x = :x, keep = 1", 4 + 4 + 9)] {
                let logical_image = old_payload + (4 + 1 + x_payload) + keep_assignment;
                let exact = fixed_bytes + logical_image.max(post.len());
                // One candidate, one predicate and two one-character operands
                // add 1 + 1 + 2 + 2 work units beyond the logical bytes.
                let exact_work = exact + 6;
                for (bytes, work, result) in [
                    (exact - 1, 10_000, flower_sql::SQL_BUDGET),
                    (exact, 10_000, "1"),
                    (10_000, exact_work - 1, flower_sql::SQL_BUDGET),
                    (10_000, exact_work, "1"),
                ] {
                    let dir = tempfile::tempdir().unwrap();
                    let path = dir.path().join("group.redb");
                    let mut f = Fixture {
                        engine: Engine::new(GroupStore::create(&path).unwrap()),
                        path,
                    };
                    let rt = NativeRuntime::new(&APP);
                    let Value::Object(mut manifest) = rt.manifest().unwrap() else {
                        unreachable!()
                    };
                    let Some(Value::Array(plans)) = manifest.get_mut("sql") else {
                        unreachable!()
                    };
                    let Value::Object(plan) = &mut plans[0] else {
                        unreachable!()
                    };
                    plan.insert(
                        "statement".into(),
                        Value::from(format!("UPDATE rows SET {sets} WHERE _key = 'a'")),
                    );
                    plan.insert("bytes".into(), Value::Number(bytes as f64));
                    plan.insert("work".into(), Value::Number(work as f64));
                    f.engine
                        .deploy(
                            b"db",
                            "tasks",
                            [1; 32],
                            b"",
                            &Value::Object(manifest),
                            Box::new(rt),
                        )
                        .unwrap();
                    f.mutate("admin", "seed", Value::Object(Default::default()))
                        .unwrap();
                    assert_eq!(
                        f.mutate("admin", "caught", params.clone()).unwrap(),
                        Value::from(result),
                        "{sets}, {bytes} bytes, {work} work"
                    );
                    let snapshot = f.engine.snapshot().unwrap();
                    let collection = snapshot.intern_id(b"db", b"tasks\0rows").unwrap().unwrap();
                    let stored = snapshot
                        .get_record(b"db", collection, br#""a""#)
                        .unwrap()
                        .unwrap();
                    assert_eq!(
                        stored,
                        if result == "1" {
                            post.as_bytes()
                        } else {
                            original.as_slice()
                        }
                    );
                    for key in ["before", "after"] {
                        assert_eq!(f.read("marker", id(key)), Value::from("outer"));
                    }
                }
            }
        }
    }
}

#[test]
fn point_and_set_sql_writes_advance_only_affected_entity_versions() {
    let mut f = Fixture::new("entity-sql");
    f.put("a", "p", true, false);
    f.put("b", "q", true, false);
    let version = |f: &Fixture, key: &str| {
        flower_sdk::Versioned::<Value>::decode(f.read("edit", id(key)))
            .unwrap()
            .version
    };
    let original = version(&f, "a");
    let other = version(&f, "b");
    f.exec("one", id("a")).unwrap();
    let point = version(&f, "a");
    assert_ne!(original, point);
    f.exec("move", group(Some("p"))).unwrap();
    let moved = version(&f, "a");
    assert_ne!(point, moved);
    f.exec("remove", group(Some("dest"))).unwrap();
    assert_eq!(f.read("edit", id("a")), Value::Null);
    f.put("a", "p", true, false);
    assert_ne!(original, version(&f, "a"));
    assert_eq!(other, version(&f, "b"));
}
