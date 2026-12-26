//! Named foreign-key JOINs over indexed collections with row and field policies.
use super::{CallOptions, Fixture, NativeRuntime, Principal, Value, empty, ids};
use flower_engine::json::parse_value;
use flower_sdk::{
    CollectionRef, ReadCtx, SqlBudget, SqlQuery,
    access::{FieldAccess, Operand, Policy, Rule},
    prelude::*,
};

#[derive(FlowerType)]
pub struct Task {
    owner: String,
    project: Option<String>,
    share_fk: bool,
    visible: bool,
}
#[derive(FlowerType)]
pub struct Project {
    name: String,
    owner: String,
    visible: bool,
}
fn task_policy() -> Policy {
    Policy::new()
        .read(Operand::row(&["visible"]).eq(Operand::literal(true)))
        .write(Rule::allow())
        .field(
            "project",
            FieldAccess::new()
                .read(Operand::row(&["share_fk"]).eq(Operand::literal(true)))
                .write(Rule::allow()),
        )
}
fn project_policy() -> Policy {
    Policy::new()
        .read(
            Operand::row(&["visible"])
                .eq(Operand::literal(true))
                .and(Rule::stored("permits", Operand::subject())),
        )
        .write(Rule::allow())
        .field(
            "name",
            FieldAccess::new()
                .read(Operand::row(&["owner"]).eq(Operand::subject()))
                .write(Rule::allow()),
        )
}

#[collection(name = "permits", key = String, value = String)]
pub struct Permits;
#[collection(name = "projects", key = String, value = Project, access = project_policy)]
pub struct Projects;
#[collection(name = "tasks", key = String, value = Task, access = task_policy,
             index(name = "by_project", fields(project)),
             index(name = "by_owner", fields(owner)),
             reference(target = Projects, fields(project), on_delete = cascade))]
pub struct Tasks;

#[derive(FlowerType)]
pub struct Params {
    owner: String,
    limit: u32,
}
#[derive(FlowerType)]
pub struct Joined {
    id: String,
    parent: String,
    name: Omittable<String>,
}
const STATEMENT: &str = "SELECT t._key AS id, p._key AS parent, p.name AS name
    FROM tasks AS t INNER JOIN projects AS p ON t.project = p._key
    WHERE t.owner = :owner ORDER BY p._key, t._key LIMIT :limit";
pub static JOIN: SqlQuery<Params, Joined> = SqlQuery::new(
    "joined",
    STATEMENT,
    SqlBudget::scan(6000, 4_000_000, 10_000_000),
)
.require_index();
pub static SMALL: SqlQuery<Params, Joined> =
    SqlQuery::new("small", STATEMENT, SqlBudget::scan(10, 4_096, 10_000_000)).require_index();

#[derive(FlowerType)]
pub struct Preserved {
    id: String,
    parent: Option<String>,
    name: Omittable<Option<String>>,
}
#[derive(FlowerType)]
pub struct NamedParams {
    owner: String,
    name: String,
    limit: u32,
}
const OUTER: &str = "SELECT t._key AS id, p._key AS parent, p.name AS name
    FROM tasks AS t LEFT JOIN projects AS p ON t.project = p._key
    WHERE t.owner = :owner ORDER BY p._key, t._key LIMIT :limit";
const BUDGET: SqlBudget = SqlBudget::scan(6000, 4_000_000, 10_000_000);
pub static LEFT: SqlQuery<Params, Preserved> = SqlQuery::new("left", OUTER, BUDGET).require_index();
pub static SMALL_LEFT: SqlQuery<Params, Preserved> =
    SqlQuery::new("small_left", OUTER, SqlBudget::scan(10, 4_096, 10_000_000)).require_index();
pub static NAMED: SqlQuery<NamedParams, Preserved> = SqlQuery::new(
    "left_named",
    "SELECT t._key AS id, p._key AS parent, p.name AS name
     FROM tasks AS t LEFT JOIN projects AS p ON t.project = p._key
     WHERE t.owner = :owner AND p.name = :name ORDER BY p._key, t._key LIMIT :limit",
    BUDGET,
)
.require_index();
pub static IS_NULL: SqlQuery<Params, Preserved> = SqlQuery::new(
    "left_null",
    "SELECT t._key AS id, p._key AS parent, p.name AS name
     FROM tasks AS t LEFT JOIN projects AS p ON t.project = p._key
     WHERE t.owner = :owner AND p.name IS NULL ORDER BY p._key, t._key LIMIT :limit",
    BUDGET,
)
.require_index();

fn params(limit: u32) -> Params {
    Params {
        owner: "work".into(),
        limit,
    }
}
#[query(timeout = "15s")]
pub fn joined(ctx: &mut QueryCtx<'_, '_>, owner: String, limit: u32) -> Result<Vec<Joined>> {
    JOIN.run(ctx, &Params { owner, limit })
}
#[query]
pub fn preserved(ctx: &mut QueryCtx<'_, '_>, owner: String, limit: u32) -> Result<Vec<Preserved>> {
    LEFT.run(ctx, &Params { owner, limit })
}
#[query]
pub fn manual(ctx: &mut QueryCtx<'_, '_>, owner: String, limit: u32) -> Result<Vec<Preserved>> {
    assemble(ctx, owner, limit, false)
}
#[query]
pub fn manual_left(
    ctx: &mut QueryCtx<'_, '_>,
    owner: String,
    limit: u32,
) -> Result<Vec<Preserved>> {
    assemble(ctx, owner, limit, true)
}
fn assemble(
    ctx: &mut QueryCtx<'_, '_>,
    owner: String,
    limit: u32,
    preserve: bool,
) -> Result<Vec<Preserved>> {
    use std::collections::{HashMap, hash_map::Entry};
    let mut bounds = flower_sdk::RangeBounds::limited(100);
    bounds.prefix.push(Value::from(owner));
    let children = ctx.range(CollectionRef::local(Tasks::NAME), "by_owner", bounds)?;
    assert!(children.cursor.is_none(), "this fixture fits on one page");
    let mut parents = HashMap::new();
    let mut rows = Vec::new();
    for child in children.rows {
        let parent = match child.value.as_object().unwrap().get("project") {
            Some(Value::String(id)) => {
                let found = match parents.entry(id.clone()) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => {
                        let found = ctx.get(
                            CollectionRef::local(Projects::NAME),
                            &Value::from(id.as_str()),
                        )?;
                        entry.insert(found)
                    }
                };
                found.as_ref().map(|row| (id, row))
            }
            _ => None,
        };
        let (parent, name) = match parent {
            Some((id, row)) => (
                Some(id.clone()),
                Omittable::decode_field(row.as_object().unwrap().get("name").cloned())?,
            ),
            None if preserve => (None, Omittable::Present(None)),
            None => continue,
        };
        rows.push(Preserved {
            id: String::decode(child.key)?,
            parent,
            name,
        });
    }
    rows.sort_by(|a, b| (&a.parent, &a.id).cmp(&(&b.parent, &b.id)));
    rows.truncate(limit as usize);
    Ok(rows)
}

#[query(name = "small")]
pub fn small_method(ctx: &mut QueryCtx<'_, '_>) -> Result<Value> {
    Ok(match SMALL.run(ctx, &params(100)) {
        Ok(rows) => rows.encode()?,
        Err(error) => Value::String(error.code),
    })
}
#[query(name = "small_left")]
pub fn small_left_method(ctx: &mut QueryCtx<'_, '_>) -> Result<Value> {
    Ok(match SMALL_LEFT.run(ctx, &params(100)) {
        Ok(rows) => rows.encode()?,
        Err(error) => Value::String(error.code),
    })
}
#[mutation]
pub fn write(
    ctx: &mut MutationCtx<'_, '_>,
    table: String,
    id: String,
    row: Option<Value>,
) -> Result<()> {
    let source = CollectionRef::local(&table);
    match row {
        Some(row) => ctx.set(source, &Value::from(id), row),
        None => ctx.delete(source, &Value::from(id)),
    }
}
#[mutation]
pub fn store_null_task(ctx: &mut MutationCtx<'_, '_>, id: String) -> Result<()> {
    ctx.set(
        CollectionRef::local(Tasks::NAME),
        &Value::from(id),
        Value::Null,
    )
}
#[mutation]
pub fn staged_abort(ctx: &mut MutationCtx<'_, '_>, project: Project) -> Result<()> {
    Projects::set(ctx, &"shared".into(), &project)?;
    let inner = JOIN.run(ctx, &params(20))?.encode()?;
    let outer = LEFT.run(ctx, &params(20))?.encode()?;
    let mut error = flower_sdk::fail("abort_test", "discard the staged rename");
    error.details = Some(Value::Array(vec![inner, outer]));
    Err(error)
}

#[mutation]
pub fn complete_reference(ctx: &mut MutationCtx<'_, '_>) -> Result<Value> {
    let parent = String::from("new-parent");
    Tasks::set(
        ctx,
        &String::from("new-task"),
        &Task {
            owner: "work".into(),
            project: Some(parent.clone()),
            share_fk: true,
            visible: true,
        },
    )?;
    // The parent is absent in this snapshot. Establish the FK in the same
    // mutation before commit, then repeat against the updated overlay.
    let before = JOIN.run(ctx, &params(20))?.encode()?;
    let outer_before = LEFT.run(ctx, &params(20))?.encode()?;
    Projects::set(ctx, &parent, &project("ada", true, "New"))?;
    let after = JOIN.run(ctx, &params(20))?.encode()?;
    let outer_after = LEFT.run(ctx, &params(20))?.encode()?;
    Ok(Value::Array(vec![before, after, outer_before, outer_after]))
}

#[mutation]
pub fn seed_pairs(ctx: &mut MutationCtx<'_, '_>, start: u32, count: u32) -> Result<()> {
    for number in start..start + count {
        let id = format!("pair-{number:05}");
        Projects::set(
            ctx,
            &id,
            &Project {
                owner: "ada".into(),
                visible: true,
                name: "shared name".into(),
            },
        )?;
        Tasks::set(
            ctx,
            &id,
            &Task {
                owner: "work".into(),
                project: Some(id.clone()),
                share_fk: true,
                visible: true,
            },
        )?;
    }
    Ok(())
}

static APP: App = App::new(&[
    &Permits,
    &Projects,
    &Tasks,
    &JOIN,
    &SMALL,
    &JOINED,
    &MANUAL,
    &SMALL_METHOD,
    &WRITE,
    &STORE_NULL_TASK,
    &STAGED_ABORT,
    &SEED_PAIRS,
    &COMPLETE_REFERENCE,
    &LEFT,
    &SMALL_LEFT,
    &NAMED,
    &IS_NULL,
    &PRESERVED,
    &MANUAL_LEFT,
    &SMALL_LEFT_METHOD,
    &super::app::RAW,
]);

fn fixture(name: &str) -> Fixture {
    let manifest = NativeRuntime::new(&APP).manifest().unwrap();
    Fixture::with_app(name, manifest, &APP)
}

fn manifest_json() -> serde_json::Value {
    let manifest = NativeRuntime::new(&APP).manifest().unwrap();
    serde_json::from_str(&manifest.canonical_json().unwrap()).unwrap()
}

fn write_row(f: &mut Fixture, table: &str, id: &str, row: Option<Value>) {
    f.mutate(
        "write",
        WriteArgs {
            table: table.into(),
            id: id.into(),
            row,
        }
        .encode()
        .unwrap(),
    )
    .unwrap();
}
fn project(owner: &str, visible: bool, name: &str) -> Project {
    Project {
        name: name.into(),
        owner: owner.into(),
        visible,
    }
}
fn put_project(f: &mut Fixture, id: &str, owner: &str, visible: bool, name: &str) {
    write_row(
        f,
        "projects",
        id,
        Some(project(owner, visible, name).encode().unwrap()),
    );
}
fn put_task(f: &mut Fixture, id: &str, project: Option<&str>, share_fk: bool) {
    write_row(
        f,
        "tasks",
        id,
        Some(
            Task {
                owner: "work".into(),
                project: project.map(Into::into),
                share_fk,
                visible: true,
            }
            .encode()
            .unwrap(),
        ),
    );
}
fn permit(f: &mut Fixture, who: &str) {
    write_row(f, "permits", who, Some(Value::from("ok")));
}
fn result(f: &Fixture, limit: u32) -> Value {
    f.query("joined", params(limit).encode().unwrap()).unwrap()
}

#[test]
fn both_joins_apply_each_callers_rules_before_matching_and_projecting() {
    let mut f = fixture("inner-policy");
    assert_eq!(result(&f, 20), Value::Array(Vec::new()));
    permit(&mut f, "ada");
    permit(&mut f, "bob");
    put_project(&mut f, "shared", "ada", true, "Alpha");
    put_project(&mut f, "hidden", "ada", false, "Secret");
    put_project(&mut f, "masked", "bob", true, "Beta");
    for (id, project, share_fk) in [
        ("b", Some("shared"), true),
        ("a", Some("shared"), true),
        ("c", Some("masked"), true),
        ("d", Some("hidden"), true),
        ("e", Some("shared"), false),
        ("f", None, true),
    ] {
        put_task(&mut f, id, project, share_fk);
    }
    write_row(
        &mut f,
        "tasks",
        "unreadable",
        Some(
            Task {
                owner: "work".into(),
                project: Some("shared".into()),
                share_fk: true,
                visible: false,
            }
            .encode()
            .unwrap(),
        ),
    );
    let ours = result(&f, 20);
    assert_eq!(
        ours,
        f.query("manual", params(20).encode().unwrap()).unwrap()
    );
    assert_eq!(ours, parse_value(br#"[{"id":"c","parent":"masked"},{"id":"a","parent":"shared","name":"Alpha"},{"id":"b","parent":"shared","name":"Alpha"}]"#).unwrap());
    assert_eq!(ids(&result(&f, 2)), ["c", "a"]);
    let as_bob = CallOptions {
        principal: Some(Principal::new("bob".into(), None, None).unwrap()),
        ..Default::default()
    };
    let theirs = f
        .engine
        .invoke_query(
            b"db",
            "sql",
            "joined",
            &params(20).encode().unwrap(),
            &as_bob,
        )
        .unwrap();
    assert_eq!(theirs, parse_value(br#"[{"id":"c","parent":"masked","name":"Beta"},{"id":"a","parent":"shared"},{"id":"b","parent":"shared"}]"#).unwrap());
    assert_eq!(
        theirs,
        f.engine
            .invoke_query(
                b"db",
                "sql",
                "manual",
                &params(20).encode().unwrap(),
                &as_bob
            )
            .unwrap()
    );
    let outer = f.query("preserved", params(20).encode().unwrap()).unwrap();
    let expected = parse_value(
        br#"[
        {"id":"d","parent":null,"name":null},
        {"id":"e","parent":null,"name":null},
        {"id":"f","parent":null,"name":null},
        {"id":"c","parent":"masked"},
        {"id":"a","parent":"shared","name":"Alpha"},
        {"id":"b","parent":"shared","name":"Alpha"}
    ]"#,
    )
    .unwrap();
    assert_eq!(outer, expected);
    assert_eq!(
        outer,
        f.query("manual_left", params(20).encode().unwrap())
            .unwrap()
    );
    let typed = Vec::<Preserved>::decode(outer.clone()).unwrap();
    assert_eq!(typed[0].name, Omittable::Present(None));
    assert_eq!(typed[0].parent, None);
    assert_eq!(typed[3].name, Omittable::Missing);
    assert_eq!(typed[4].name, Omittable::Present(Some("Alpha".into())));
    let bob = |method| {
        f.engine
            .invoke_query(b"db", "sql", method, &params(20).encode().unwrap(), &as_bob)
            .unwrap()
    };
    assert_eq!(bob("preserved"), bob("manual_left"));
    assert_eq!(
        ids(&f.query("preserved", params(2).encode().unwrap()).unwrap()),
        ["d", "e"]
    );
    // The masked field of the matched "c" is missing, so IS NULL is
    // unknown there. The extension of "d", "e" and "f" is explicit NULL.
    assert_eq!(
        ids(&f.sql("left_null", params(20).encode().unwrap()).unwrap()),
        ["d", "e", "f"]
    );
    let named = |name: &str| {
        f.sql(
            "left_named",
            NamedParams {
                name: name.into(),
                limit: 20,
                owner: "work".into(),
            }
            .encode()
            .unwrap(),
        )
        .unwrap()
    };
    assert_eq!(ids(&named("Alpha")), ["a", "b"]);
    assert!(ids(&named("Secret")).is_empty());
    let aborted = f
        .mutate(
            "staged_abort",
            StagedAbortArgs {
                project: project("ada", true, "Temp"),
            }
            .encode()
            .unwrap(),
        )
        .unwrap_err();
    assert_eq!(aborted.code, "abort_test");
    let details = aborted.details.unwrap();
    let staged = details.as_array().unwrap();
    assert_eq!(
        staged[0].as_array().unwrap()[1].as_object().unwrap()["name"],
        Value::from("Temp")
    );
    assert_eq!(
        staged[1].as_array().unwrap()[4].as_object().unwrap()["name"],
        Value::from("Temp")
    );
    assert_eq!(
        f.query("preserved", params(20).encode().unwrap()).unwrap(),
        outer
    );
    assert_eq!(result(&f, 20), ours);
    write_row(&mut f, "projects", "shared", None);
    assert_eq!(ids(&result(&f, 20)), ["c"]);
    assert_eq!(
        ids(&f.query("preserved", params(20).encode().unwrap()).unwrap()),
        ["d", "f", "c"]
    );
}

#[test]
fn missing_parent_reads_observe_the_same_mutations_staged_insert() {
    let mut f = fixture("inner-staged-insert");
    permit(&mut f, "ada");
    let results = f.mutate("complete_reference", empty()).unwrap();
    let answers = results.as_array().unwrap();
    assert!(answers[0].as_array().unwrap().is_empty());
    assert_eq!(ids(&answers[1]), ["new-task"]);
    assert_eq!(result(&f, 20), answers[1]);
    assert_eq!(
        answers[2],
        parse_value(br#"[{"id":"new-task","parent":null,"name":null}]"#).unwrap()
    );
    assert_eq!(answers[3], answers[1]);
}

#[test]
fn parent_and_policy_point_dependencies_reuse_and_repair_the_cached_answer() {
    use flower_engine::engine::{MutationOptions, PrepareOutcome};
    let mut f = fixture("join-repair");
    let reader = f.engine.reader();
    reader.set_query_cache_bytes(1 << 20);
    let mut position = 0;
    let mut write = |table: &str, id: &str, row: Option<Value>| {
        let args = WriteArgs {
            table: table.into(),
            id: id.into(),
            row,
        }
        .encode()
        .unwrap();
        let options = MutationOptions {
            call: Fixture::who(),
            ..Default::default()
        };
        let PrepareOutcome::Patch(prepared) = f
            .engine
            .prepare_mutation(b"db", "sql", "write", &args, &options)
            .unwrap()
        else {
            panic!("expected a prepared mutation")
        };
        position += 1;
        f.engine
            .apply_patch(&prepared.patch, position)
            .unwrap()
            .result
            .unwrap();
    };
    let query = |method: &str, args: Value, expect_hit: bool| {
        let before = reader.query_cache_stats();
        let value = reader
            .invoke_query(b"db", "sql", method, &args, &Fixture::who())
            .unwrap();
        let after = reader.query_cache_stats();
        assert_eq!(
            (after.hits - before.hits, after.misses - before.misses),
            if expect_hit { (1, 0) } else { (0, 1) },
            "{method}"
        );
        value
    };
    let joined = |hit| query("joined", params(20).encode().unwrap(), hit);
    let outer = |hit| query("preserved", params(20).encode().unwrap(), hit);
    let small = |hit| {
        let inner = query("small", empty(), hit);
        assert_eq!(inner, query("small_left", empty(), hit));
        inner
    };
    let parent = |name: &str| Some(project("ada", true, name).encode().unwrap());
    let child = Some(
        Task {
            owner: "work".into(),
            project: Some("shared".into()),
            share_fk: true,
            visible: true,
        }
        .encode()
        .unwrap(),
    );
    let permit = Some(Value::from("ok"));
    write("permits", "ada", permit.clone());
    write("projects", "shared", parent("Before"));
    write("tasks", "a", child.clone());
    let original = joined(false);
    assert_eq!(joined(true), original);
    assert_eq!(outer(false), original);
    assert_eq!(outer(true), original);
    write("projects", "other", parent("Elsewhere"));
    assert_eq!(joined(true), original);
    assert_eq!(outer(true), original);
    write("projects", "shared", parent("After"));
    let renamed = joined(false);
    assert_ne!(renamed, original);
    assert_eq!(outer(false), renamed);
    write("permits", "ada", None);
    assert!(joined(false).as_array().unwrap().is_empty());
    let extended = parse_value(br#"[{"id":"a","parent":null,"name":null}]"#).unwrap();
    assert_eq!(outer(false), extended);
    assert_eq!(outer(true), extended);
    write("permits", "ada", permit.clone());
    assert_eq!(joined(false), renamed);
    assert_eq!(outer(false), renamed);

    // The guest catches a budget error and returns its code. Its cached
    // answer still tracks the offending record or overfull equality bucket.
    let budget = Value::from(flower_sql::SQL_BUDGET);
    for (table, key, large, fixed) in [
        (
            "projects",
            "shared",
            parent(&"x".repeat(8192)),
            parent("Fits"),
        ),
        (
            "permits",
            "ada",
            Some(Value::from("x".repeat(8192))),
            permit,
        ),
    ] {
        write(table, key, large);
        assert_eq!(small(false), budget);
        assert_eq!(small(true), budget);
        write("projects", "other", parent(table));
        assert_eq!(small(true), budget);
        write(table, key, fixed);
        assert_eq!(ids(&small(false)), ["a"]);
        assert_eq!(ids(&small(true)), ["a"]);
    }
    // Reading the oversized invisible parent fails before LEFT can extend.
    // Once that row fits, the same committed child returns explicit NULLs.
    write(
        "projects",
        "shared",
        Some(project("ada", false, &"x".repeat(8192)).encode().unwrap()),
    );
    assert_eq!(query("small_left", empty(), false), budget);
    write(
        "projects",
        "shared",
        Some(project("ada", false, "Hidden").encode().unwrap()),
    );
    assert_eq!(query("small_left", empty(), false), extended);
    write("projects", "shared", parent("Fits"));
    for i in 0..10 {
        write("tasks", &format!("extra-{i}"), child.clone());
    }
    assert_eq!(small(false), budget);
    assert_eq!(small(true), budget);
    for i in 0..10 {
        write("tasks", &format!("extra-{i}"), None);
    }
    assert_eq!(ids(&small(false)), ["a"]);
    assert_eq!(ids(&small(true)), ["a"]);
}

#[test]
fn rejected_join_work_leaves_the_callers_fuel_margin() {
    let mut definition = manifest_json();
    for plan in definition["sql"].as_array_mut().unwrap() {
        if matches!(plan["name"].as_str(), Some("small" | "small_left")) {
            plan["work"] = 100_000.into();
            plan["bytes"] = 200_000.into();
        }
    }
    for method in definition["definitions"].as_array_mut().unwrap() {
        if matches!(method["name"].as_str(), Some("small" | "small_left")) {
            method["timeout_ms"] = 120.into(); // 120,000 units of invocation fuel
        } else if method["name"] == "raw" {
            method["timeout_ms"] = 90.into();
        }
    }
    let manifest = parse_value(&serde_json::to_vec(&definition).unwrap()).unwrap();
    let mut f = Fixture::with_app("join-work-margin", manifest, &APP);
    permit(&mut f, "ada");
    put_project(&mut f, "shared", "ada", true, &"x".repeat(80_000));
    put_task(&mut f, "a", Some("shared"), true);
    for method in ["small", "small_left"] {
        // Reading the parent fits. Visiting its 80,000-byte name again would
        // take total work over 160,000. Only the SQL ceiling is exhausted.
        assert_eq!(
            f.query(method, empty()).unwrap(),
            Value::from(flower_sql::SQL_BUDGET)
        );
        // The same query exhausts the lower 90,000-unit invocation limit.
        assert_eq!(
            f.sql(method, params(100).encode().unwrap())
                .unwrap_err()
                .code,
            "budget_exhausted"
        );
    }
}

#[test]
fn oversized_driving_selectors_fail_without_retaining_their_addresses() {
    let mut manifest = NativeRuntime::new(&APP).manifest().unwrap();
    let Value::Object(root) = &mut manifest else {
        unreachable!()
    };
    let Some(Value::Array(plans)) = root.get_mut("sql") else {
        unreachable!()
    };
    // Both selectors fit as SQL literals. Their canonical JSON keys exceed
    // the 4 KiB input budget once the control characters are escaped.
    let escaped = "\u{1}".repeat(1024);
    for plan in plans {
        let Value::Object(decl) = plan else {
            unreachable!()
        };
        let field = match decl["name"].as_str() {
            Some("small") => "t._key",
            Some("small_left") => "t.owner",
            _ => continue,
        };
        let statement = decl["statement"]
            .as_str()
            .unwrap()
            .replace("t.owner = :owner", &format!("{field} = '{escaped}'"));
        decl.insert("statement".into(), Value::from(statement));
    }
    let f = Fixture::with_app("oversized-driving-keys", manifest, &APP);
    for method in ["small", "small_left"] {
        let args = empty();
        let options = Fixture::who();
        let view = f.engine.reader().view().unwrap();
        let auth = view
            .authorize(b"db", "sql", method, &args, &options)
            .unwrap();
        let (answer, cert) = view.query_certified(b"db", &auth, &args, &options).unwrap();
        assert_eq!(answer, Value::from(flower_sql::SQL_BUDGET));
        assert_eq!(cert.dependencies(), 0, "{method}");
        assert!(!cert.is_broad());
    }
}

#[test]
fn oversized_join_policy_keys_stop_before_reading_or_certifying_the_target() {
    let certified = |f: &Fixture, method: &str, subject: String, claims: Option<Value>| {
        let options = CallOptions {
            principal: Some(Principal::new(subject, None, claims).unwrap()),
            ..Default::default()
        };
        let args = empty();
        let view = f.engine.reader().view().unwrap();
        let auth = view
            .authorize(b"db", "sql", method, &args, &options)
            .unwrap();
        view.query_certified(b"db", &auth, &args, &options).unwrap()
    };
    let mut f = fixture("oversized-policy-key");
    put_project(&mut f, "shared", "ada", true, "Fits");
    put_task(&mut f, "a", Some("shared"), true);
    for method in ["small", "small_left"] {
        let (ordinary, missing_permit) = certified(&f, method, "no-permit".into(), None);
        assert!(ordinary.as_array().is_some());
        // Both keys exceed the 4 KiB SQL ceiling, the second only after JSON
        // escaping. Neither target can repair the error by changing its row.
        for subject in ["s".repeat(65_536), "\u{1}".repeat(1024)] {
            let (answer, rejected) = certified(&f, method, subject, None);
            assert_eq!(answer, Value::from(flower_sql::SQL_BUDGET));
            assert!(!rejected.is_broad());
            assert_eq!(rejected.dependencies() + 1, missing_permit.dependencies());
            assert!(rejected.allocation_cost() < 4096);
        }
    }

    // Fourteen references to one claim, the clock and a final claim make
    // one physical lookup. A missing final component suppresses the lookup
    // even if the earlier components would overflow a complete key.
    let mut operands = vec![Operand::claim(&["part"]); 14];
    operands.extend([Operand::now(), Operand::claim(&["last"])]);
    let rule = Rule::stored("permits", Operand::list(operands))
        .to_value()
        .canonical_json()
        .unwrap();
    let mut definition = manifest_json();
    let mut types = vec![serde_json::json!({"type":"string"}); 14];
    types.extend([
        serde_json::json!({"type":"number"}),
        serde_json::json!({"type":"string"}),
    ]);
    for collection in definition["collections"].as_array_mut().unwrap() {
        if collection["name"] == "projects" {
            collection["access"]["read"] = serde_json::from_str(&rule).unwrap();
        } else if collection["name"] == "permits" {
            collection["key"] = serde_json::json!({"type":"tuple","elements":types});
        }
    }
    let manifest = parse_value(&serde_json::to_vec(&definition).unwrap()).unwrap();
    let mut f = Fixture::with_app("oversized-composite-policy-key", manifest, &APP);
    put_project(&mut f, "shared", "ada", true, "Fits");
    put_task(&mut f, "a", Some("shared"), true);
    for method in ["small", "small_left"] {
        let query = |bytes: Option<usize>, last| {
            use flower_engine::certificate::Validity;
            let mut claims = std::collections::BTreeMap::new();
            if let Some(size) = bytes {
                claims.insert("part".into(), Value::from("x".repeat(size)));
            }
            if last {
                claims.insert("last".into(), Value::from("end"));
            }
            let (answer, certificate) =
                certified(&f, method, "ada".into(), Some(Value::Object(claims)));
            assert_eq!(
                certificate.validity(),
                if bytes.is_some() {
                    Validity::Polled
                } else {
                    Validity::Stable
                }
            );
            (answer, certificate.dependencies())
        };
        let (small, probed) = query(Some(8), true);
        assert!(small.as_array().is_some());
        let (incomplete, skipped) = query(Some(65_536), false);
        assert_eq!(incomplete, small);
        assert_eq!(skipped + 1, probed);
        assert_eq!(query(None, true), (incomplete, skipped));
        for bytes in [512, 65_536] {
            let (rejected, dependencies) = query(Some(bytes), true);
            assert_eq!(rejected, Value::from(flower_sql::SQL_BUDGET));
            assert_eq!(dependencies, skipped);
        }
    }
}

#[test]
fn joins_charge_each_left_candidate_rejected_by_policy_or_inner_matching() {
    for visible in [true, false] {
        let child = Task {
            owner: "work".into(),
            project: None,
            share_fk: true,
            visible,
        }
        .encode()
        .unwrap();
        let key = Value::from("work");
        // The point read charges the canonical key and row plus one 128-byte
        // entry. Both a hidden child and an unmatched child cost one visit.
        let input_work =
            key.canonical_json().unwrap().len() + child.canonical_json().unwrap().len() + 128;
        let mut definition = manifest_json();
        for plan in definition["sql"].as_array_mut().unwrap() {
            let (statement, work) = match plan["name"].as_str() {
                Some("small") => (STATEMENT, input_work),
                Some("joined") => (STATEMENT, input_work + 1),
                Some("small_left") => (OUTER, input_work),
                Some("left") => (OUTER, input_work + 1),
                _ => continue,
            };
            plan["statement"] = statement
                .replace("t.owner = :owner", "t._key = :owner")
                .into();
            plan["work"] = work.into();
        }
        let manifest = parse_value(&serde_json::to_vec(&definition).unwrap()).unwrap();
        let mut f = Fixture::with_app(&format!("inner-rejected-work-{visible}"), manifest, &APP);
        write_row(&mut f, "tasks", "work", Some(child));
        let args = params(1).encode().unwrap();
        assert_eq!(
            f.sql("small", args.clone()).unwrap_err().code,
            flower_sql::SQL_BUDGET
        );
        assert_eq!(
            f.sql("joined", args.clone()).unwrap(),
            Value::Array(Vec::new())
        );
        if !visible {
            assert_eq!(
                f.sql("small_left", args.clone()).unwrap_err().code,
                flower_sql::SQL_BUDGET
            );
            assert_eq!(f.sql("left", args).unwrap(), Value::Array(Vec::new()));
        }
    }
}

#[test]
fn a_row_only_policy_preserves_required_right_fields() {
    let mut definition = manifest_json();
    for plan in definition["sql"].as_array_mut().unwrap() {
        let field = plan["row"]["fields"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|f| f["name"] == "name")
            .unwrap();
        field["optional"] = false.into();
    }
    let bind = |definition: &serde_json::Value| {
        let manifest = parse_value(&serde_json::to_vec(definition).unwrap()).unwrap();
        flower_engine::descriptors::load_module(&manifest)
    };
    assert!(bind(&definition).is_err());
    let projects = definition["collections"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|c| c["name"] == "projects")
        .unwrap();
    projects["access"]["fields"]
        .as_object_mut()
        .unwrap()
        .clear();
    assert!(bind(&definition).is_ok());
}

fn task_declaration(manifest: &mut Value) -> &mut std::collections::BTreeMap<String, Value> {
    let Value::Object(root) = manifest else {
        unreachable!()
    };
    let Some(Value::Array(collections)) = root.get_mut("collections") else {
        unreachable!()
    };
    let tasks = collections
        .iter_mut()
        .find(|c| c.as_object().unwrap()["name"] == Value::from("tasks"))
        .unwrap();
    let Value::Object(tasks) = tasks else {
        unreachable!()
    };
    tasks
}

#[test]
fn nullable_task_schema_deploys_and_runs_both_indexed_joins() {
    let mut manifest = NativeRuntime::new(&APP).manifest().unwrap();
    task_declaration(&mut manifest)
        .insert("value".into(), Option::<Task>::SCHEMA.to_value().unwrap());
    let mut f = Fixture::with_app("nullable-task-joins", manifest, &APP);
    permit(&mut f, "ada");
    put_project(&mut f, "shared", "ada", true, "Alpha");
    put_task(&mut f, "a", Some("shared"), true);
    let expected = parse_value(br#"[{"id":"a","parent":"shared","name":"Alpha"}]"#).unwrap();
    for query in ["joined", "preserved"] {
        assert_eq!(
            f.query(query, params(1).encode().unwrap()).unwrap(),
            expected
        );
    }
    // Replacing an object with NULL removes it from both declared indexes.
    // Restoring its fields puts it back into the owner bucket.
    f.mutate(
        "store_null_task",
        StoreNullTaskArgs { id: "a".into() }.encode().unwrap(),
    )
    .unwrap();
    {
        let read = f.engine.store().begin_read().unwrap();
        let tasks = read.intern_id(b"db", b"sql\0tasks").unwrap().unwrap();
        assert_eq!(
            read.get_record(b"db", tasks, br#""a""#).unwrap().as_deref(),
            Some(b"null".as_slice())
        );
        for index in ["by_owner", "by_project"] {
            let name = flower_engine::host::qualify_index("sql", "tasks", index);
            let id = read.intern_id(b"db", name.as_bytes()).unwrap().unwrap();
            assert!(
                read.scan_index(b"db", id, 1, &[], Default::default())
                    .unwrap()
                    .is_empty()
            );
        }
    }
    for query in ["joined", "preserved"] {
        assert_eq!(
            f.query(query, params(1).encode().unwrap()).unwrap(),
            Value::Array(Vec::new())
        );
    }
    put_task(&mut f, "a", Some("shared"), true);
    assert_eq!(
        f.query("preserved", params(1).encode().unwrap()).unwrap(),
        expected
    );
}

#[test]
fn manifest_diagnostic_names_the_join_plan_and_qualifier_utf8_range() {
    let mut manifest = NativeRuntime::new(&APP).manifest().unwrap();
    let Value::Object(root) = &mut manifest else {
        panic!()
    };
    let Some(Value::Array(plans)) = root.get_mut("sql") else {
        panic!()
    };
    let Value::Object(plan) = &mut plans[0] else {
        panic!()
    };
    let name = plan["name"].as_str().unwrap().to_owned();
    let sql = "SELECT 'é' AS title, wrong.name FROM tasks AS t LEFT JOIN projects AS p ON t.project = p._key LIMIT 1";
    plan.insert("statement".into(), Value::from(sql));
    let failure: flower_sdk::Failure = flower_engine::descriptors::load_module(&manifest)
        .unwrap_err()
        .into();
    let start = sql.find("wrong").unwrap();
    assert_eq!(failure.code, "invalid_manifest");
    assert!(
        failure.message.contains(&format!(
            "SQL `{name}`: unknown JOIN source qualifier `wrong` (UTF-8 bytes {start}..{})",
            start + "wrong".len()
        )),
        "{}",
        failure.message
    );
}

#[test]
fn deployment_rechecks_reference_and_required_left_index() {
    for field in ["references", "indexes"] {
        let mut f = fixture(&format!("join-redeploy-{field}"));
        let mut manifest = NativeRuntime::new(&APP).manifest().unwrap();
        let Some(Value::Array(list)) = task_declaration(&mut manifest).get_mut(field) else {
            unreachable!()
        };
        if field == "indexes" {
            list.retain(|i| i.as_object().unwrap()["name"] != Value::from("by_owner"));
        } else {
            list.clear();
        }
        let error = f
            .engine
            .deploy(
                b"db",
                "sql",
                [95; 32],
                b"",
                &manifest,
                Box::new(NativeRuntime::new(&APP)),
            )
            .unwrap_err();
        let diagnostic = error.message;
        assert!(
            diagnostic.contains(if field == "indexes" {
                "requires an index"
            } else {
                "declared single-field reference"
            }),
            "{diagnostic}"
        );
        assert!(result(&f, 1).as_array().unwrap().is_empty());
    }
}

#[test]
fn join_certificates_can_track_more_than_the_default_dependencies() {
    let mut manifest = NativeRuntime::new(&APP).manifest().unwrap();
    let Value::Object(root) = &mut manifest else {
        unreachable!()
    };
    let Some(Value::Array(collections)) = root.get_mut("collections") else {
        unreachable!()
    };
    let projects = collections
        .iter_mut()
        .find(|c| c.as_object().unwrap()["name"] == Value::from("projects"))
        .unwrap();
    let Value::Object(projects) = projects else {
        unreachable!()
    };
    let Some(Value::Object(policy)) = projects.get_mut("access") else {
        unreachable!()
    };
    let read = policy.remove("read").unwrap();
    let before_expiry = Operand::now()
        .lt(Operand::literal(Value::Number(200.0)))
        .to_value();
    policy.insert(
        "read".into(),
        Value::Object([("all".into(), Value::Array(vec![read, before_expiry]))].into()),
    );
    let mut f = Fixture::with_app("join-broad", manifest, &APP);
    permit(&mut f, "ada");
    // 2,048 left records plus 2,048 right records, the equality bucket and
    // the permit record exceed the default 4,096-dependency limit.
    for start in (0..2048).step_by(128) {
        f.mutate(
            "seed_pairs",
            SeedPairsArgs { start, count: 128 }.encode().unwrap(),
        )
        .unwrap();
    }
    let args = params(1).encode().unwrap();
    let reader = f.engine.reader();
    // At one revision the access rule alone expires. Raising the limit
    // changes the precision of the certificate but preserves clock wakes.
    let default = reader.certificate_max_dependencies();
    for (limit, timestamp, expected) in [
        (default, 199, vec!["pair-00000"]),
        (default, 200, vec![]),
        (8192, 199, vec!["pair-00000"]),
    ] {
        reader.set_certificate_max_dependencies(limit);
        let view = reader.view().unwrap();
        let options = CallOptions {
            timestamp_ms: Some(timestamp),
            ..Fixture::who()
        };
        let auth = view
            .authorize(b"db", "sql", "joined", &args, &options)
            .unwrap();
        let (answer, certificate) = view.query_certified(b"db", &auth, &args, &options).unwrap();
        assert_eq!(ids(&answer), expected);
        assert_eq!(certificate.is_broad(), limit == default);
        if limit > default {
            assert!(certificate.dependencies() > default);
        }
        assert_eq!(
            certificate.validity(),
            flower_engine::certificate::Validity::Polled
        );
        assert!(!certificate.reads_keys());
    }
}
