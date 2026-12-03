extern crate alloc;

use flower_sdk::{FlowerType, SqlBudget, Value, typed::Omittable};
use flower_sql::{Access, Index, Plan, SQL_BUDGET, SQL_INVALID, SourceSchema, named_sources};

#[derive(FlowerType)]
struct Task {
    owner: String,
    project: Option<String>,
}

#[derive(FlowerType)]
struct Project {
    name: String,
}

#[derive(FlowerType, PartialEq, Debug)]
struct Output {
    id: String,
    name: Omittable<String>,
}

#[derive(FlowerType)]
struct Args {
    owner: String,
    limit: u32,
}

const SELECT: &str = "SELECT t._key AS id, p.name FROM tasks AS t
    INNER JOIN projects AS p ON t.project = p._key
    WHERE t.owner = :owner ORDER BY p.name DESC LIMIT :limit";

fn source<T: FlowerType>(redactable: bool) -> SourceSchema {
    SourceSchema {
        key: String::SCHEMA,
        value: T::SCHEMA,
        redactable,
    }
}

fn bind(sql: &str) -> flower_sdk::Result<Plan> {
    Plan::bind_join(
        sql,
        source::<Task>(false),
        source::<Project>(true),
        Args::SCHEMA,
        Output::SCHEMA,
        SqlBudget::new(100, 100_000, 100_000),
    )
}

#[test]
fn left_index_and_right_primary_key_are_independent() {
    let (left, right) = named_sources(SELECT).unwrap();
    let right = right.unwrap();
    assert_eq!(
        (
            left.as_str(),
            right.collection.as_str(),
            right.foreign_key.as_str()
        ),
        ("tasks", "projects", "project")
    );
    let indexes = [Index {
        name: "by_owner".into(),
        fields: vec!["owner".into()],
    }];
    let plan = bind(SELECT).unwrap().with_indexes(&indexes, false).unwrap();
    let args = Args {
        owner: "ada".into(),
        limit: 3,
    }
    .encode()
    .unwrap();
    assert!(matches!(
        plan.access(&args).unwrap(),
        Access::IndexEquality {
            index: "by_owner",
            ..
        }
    ));
    let explain = plan.explain();
    let info = explain.as_object().unwrap();
    let join = info["join"].as_object().unwrap();
    assert_eq!(join["kind"], Value::from("inner"));
    assert_eq!(join["access"], Value::from("primary_key_lookup"));
    assert_eq!(join["max_record_probes"], Value::Number(100.0));
    assert_eq!(info["max_record_probes"], Value::Number(200.0));
    assert_eq!(
        info["record_probe_scope"],
        Value::from("source_access_only")
    );
    let right_filter = SELECT.replace("t.owner = :owner", "p.name = :owner");
    assert!(
        bind(&right_filter)
            .unwrap()
            .with_indexes(&indexes, false)
            .is_err()
    );
    let reverse = SELECT.replace("t.project = p._key", "p._key = t.project");
    assert_eq!(bind(&reverse).unwrap(), bind(SELECT).unwrap());
}

#[test]
fn many_to_one_filters_visible_pairs_then_orders_by_left_key() {
    let plan = bind(SELECT).unwrap();
    let args = Args {
        owner: "ada".into(),
        limit: 3,
    }
    .encode()
    .unwrap();
    let mut ev = plan.join_evaluator(&args, 0).unwrap();
    let parent = Project {
        name: "shared".into(),
    }
    .encode()
    .unwrap();
    let masked_parent = Value::Object(Default::default());
    for (id, project, owner, right, visible_parent) in [
        ("c", Some("p"), "ada", "p", &parent),
        ("b", Some("p"), "ada", "p", &parent),
        ("a", Some("p"), "ada", "p", &parent),
        ("other", Some("p"), "bert", "p", &parent),
        ("null", None, "ada", "p", &parent),
        ("different", Some("q"), "ada", "p", &parent),
        ("masked", Some("q"), "ada", "q", &masked_parent),
    ] {
        let row = Task {
            owner: owner.into(),
            project: project.map(String::from),
        }
        .encode()
        .unwrap();
        ev.push_joined(Value::from(id), &row, &Value::from(right), visible_parent)
            .unwrap();
    }
    let result: Vec<_> = ev
        .finish()
        .unwrap()
        .into_iter()
        .map(|row| Output::decode(row).unwrap())
        .collect();
    assert_eq!(
        result,
        ["a", "b", "c"].map(|id| Output {
            id: id.into(),
            name: Omittable::Present("shared".into())
        })
    );

    let row = Task {
        owner: "ada".into(),
        project: Some("p".into()),
    }
    .encode()
    .unwrap();
    let mut ev = plan.join_evaluator(&args, 0).unwrap();
    ev.push_joined(
        Value::from("visible"),
        &row,
        &Value::from("p"),
        &masked_parent,
    )
    .unwrap();
    assert_eq!(
        Output::decode(ev.finish().unwrap().remove(0)).unwrap().name,
        Omittable::Missing
    );
}

#[test]
fn reject_invalid_join_scopes_types_and_contracts() {
    for (original, replacement) in [
        ("p.name FROM", "name FROM"),
        ("p.name FROM", "x.name FROM"),
        ("INNER JOIN projects AS p", "INNER JOIN tasks AS p"),
        ("AS p ON", "AS t ON"),
        ("t.project = p._key", "t.project = p.name"),
        ("t.project = p._key", "t.project != p._key"),
        ("AS id", "AS name"),
        ("t.project = p._key", "t.project[0] = p._key"),
        ("p.name DESC", "projects.name DESC"),
        ("INNER JOIN", "FULL JOIN"),
        ("INNER JOIN", "CROSS JOIN"),
        ("INNER JOIN", "RIGHT JOIN"),
        ("WHERE", "INNER JOIN more AS m ON t.project = m._key WHERE"),
        ("SELECT t._key AS id, p.name", "SELECT *"),
        ("FROM tasks", "FROM other.tasks"),
        ("WHERE t.owner", "WHERE p.missing"),
        ("LIMIT :limit", "LIMIT t.owner"),
    ] {
        let sql = SELECT.replace(original, replacement);
        assert_eq!(bind(&sql).unwrap_err().code, SQL_INVALID, "{sql}");
    }
    let right = SourceSchema {
        key: flower_sdk::typed::DecimalI64::SCHEMA,
        ..source::<Project>(true)
    };
    assert!(
        Plan::bind_join(
            SELECT,
            source::<Task>(false),
            right,
            Args::SCHEMA,
            Output::SCHEMA,
            SqlBudget::new(100, 100_000, 100_000)
        )
        .is_err()
    );

    #[derive(FlowerType)]
    struct Required {
        id: String,
        name: String,
    }
    let strict = |redact| {
        Plan::bind_join(
            SELECT,
            source::<Task>(true),
            source::<Project>(redact),
            Args::SCHEMA,
            Required::SCHEMA,
            SqlBudget::new(100, 100_000, 100_000),
        )
    };
    assert!(strict(false).is_ok());
    assert!(strict(true).is_err());
}

#[test]
fn join_is_rejected_by_both_single_source_entry_points() {
    for kind in ["INNER", "LEFT"] {
        let sql = format!(
            "SELECT p.name FROM tasks AS t {kind} JOIN projects AS p ON t.project = p._key LIMIT 1"
        );
        assert_eq!(flower_sql::collection(&sql).unwrap_err().code, SQL_INVALID);
        assert_eq!(
            Plan::bind_dynamic(
                &sql,
                String::SCHEMA,
                Task::SCHEMA,
                &Value::Null,
                SqlBudget::new(10, 1024, 1024),
                false
            )
            .unwrap_err()
            .code,
            SQL_INVALID
        );
    }
}

#[test]
fn right_input_uses_the_same_byte_and_work_ceiling_as_output() {
    let plan = bind(SELECT).unwrap();
    let args = Args {
        owner: "ada".into(),
        limit: 3,
    }
    .encode()
    .unwrap();
    let mut ev = plan.join_evaluator(&args, 512).unwrap();
    let capacity = ev.remaining_input_bytes();
    ev.charge_input(17).unwrap();
    assert_eq!(ev.remaining_input_bytes(), capacity - 17);
    ev.limit_work(ev.work() as u64 + 9);
    assert_eq!(ev.remaining_input_bytes(), 9);
    assert_eq!(ev.charge_input(10).unwrap_err().code, SQL_BUDGET);
}

#[test]
fn rejected_pairs_spend_the_candidate_budget() {
    let plan = Plan::bind_join(
        SELECT,
        source::<Task>(false),
        source::<Project>(true),
        Args::SCHEMA,
        Output::SCHEMA,
        SqlBudget::new(1, 100_000, 100_000),
    )
    .unwrap();
    let args = Args {
        owner: "ada".into(),
        limit: 1,
    }
    .encode()
    .unwrap();
    assert!(plan.evaluator(&args, 0).is_err());
    let mut ev = plan.join_evaluator(&args, 0).unwrap();
    let task = Task {
        owner: "ada".into(),
        project: None,
    }
    .encode()
    .unwrap();
    let parent = Project {
        name: "test".into(),
    }
    .encode()
    .unwrap();
    let push = |ev: &mut flower_sql::JoinEvaluator<'_>| {
        ev.push_joined(Value::from("a"), &task, &Value::from("p"), &parent)
    };
    push(&mut ev).unwrap();
    assert_eq!(push(&mut ev).unwrap_err().code, SQL_BUDGET);

    let mut ev = plan.join_evaluator(&args, 0).unwrap();
    let before = ev.work();
    ev.reject_candidate().unwrap();
    assert_eq!(ev.work(), before + 1);
    assert_eq!(push(&mut ev).unwrap_err().code, SQL_BUDGET);
}

#[derive(FlowerType, Debug, PartialEq)]
struct NullableOutput {
    id: String,
    parent: Option<String>,
    name: Omittable<Option<String>>,
}

const LEFT_SELECT: &str = "SELECT t._key AS id, p._key AS parent, p.name
    FROM tasks AS t LEFT JOIN projects AS p ON t.project = p._key";

fn bind_left<R: FlowerType>(statement: &str, budget: SqlBudget) -> flower_sdk::Result<Plan> {
    Plan::bind_join(
        statement,
        source::<Task>(false),
        source::<Project>(true),
        Args::SCHEMA,
        R::SCHEMA,
        budget,
    )
}

fn left_rows(filter: &str, limit: u32) -> Vec<Value> {
    let sql = format!("{LEFT_SELECT} {filter} ORDER BY p.name ASC LIMIT :limit");
    let plan = bind_left::<NullableOutput>(&sql, SqlBudget::new(10, 20_000, 20_000)).unwrap();
    let args = Args {
        owner: "Alpha".into(),
        limit,
    }
    .encode()
    .unwrap();
    let mut ev = plan.join_evaluator(&args, 0).unwrap();
    let parent = Project {
        name: "Alpha".into(),
    }
    .encode()
    .unwrap();
    let masked = Value::Object(Default::default());
    for (id, reference, right) in [
        ("visible", Some("p"), Some(&parent)),
        ("hidden", Some("hidden"), None),
        ("optional", None, None),
        ("masked_name", Some("q"), Some(&masked)),
    ] {
        let row = Task {
            owner: "ada".into(),
            project: reference.map(String::from),
        }
        .encode()
        .unwrap();
        if let Some(right) = right {
            ev.push_joined(
                Value::from(id),
                &row,
                &Value::from(reference.unwrap()),
                right,
            )
            .unwrap();
        } else {
            ev.push_unmatched(Value::from(id), &row).unwrap();
        }
    }
    ev.finish().unwrap()
}

#[test]
fn left_extension_distinguishes_unmatched_from_a_visible_masked_parent() {
    let raw = left_rows("", 10);
    let shown = raw
        .iter()
        .map(|r| r.as_object().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(shown[0]["id"], Value::from("hidden"));
    assert_eq!(shown[0]["parent"], Value::Null);
    assert_eq!(shown[0]["name"], Value::Null);
    assert_eq!(shown[1]["id"], Value::from("masked_name"));
    assert_eq!(shown[1]["parent"], Value::from("q"));
    assert!(!shown[1].contains_key("name"));
    assert_eq!(shown[2]["name"], Value::Null);
    assert_eq!(shown[3]["name"], Value::from("Alpha"));
    for row in raw {
        assert_eq!(
            NullableOutput::decode(row.clone())
                .unwrap()
                .encode()
                .unwrap(),
            row
        );
    }
    let ids = |filter, limit| {
        left_rows(filter, limit)
            .into_iter()
            .map(|r| NullableOutput::decode(r).unwrap().id)
            .collect::<Vec<_>>()
    };
    assert_eq!(ids("WHERE p.name = :owner", 10), ["visible"]);
    assert_eq!(ids("WHERE p.name IS NULL", 10), ["hidden", "optional"]);
    assert_eq!(ids("WHERE p.name IS NOT NULL", 10), ["visible"]);
    assert_eq!(ids("WHERE NOT p.name = 'other'", 10), ["visible"]);
    assert_eq!(
        ids("WHERE p._key IS NOT NULL", 10),
        ["masked_name", "visible"]
    );
    assert_eq!(ids("", 2), ["hidden", "masked_name"]);
}

#[test]
fn right_key_and_redactable_value_need_independent_null_and_omission_contracts() {
    #[derive(FlowerType)]
    struct RequiredKey {
        id: String,
        parent: String,
        name: Omittable<Option<String>>,
    }
    #[derive(FlowerType)]
    struct RequiredName {
        id: String,
        parent: Option<String>,
        name: Option<String>,
    }
    #[derive(FlowerType)]
    struct NonNullName {
        id: String,
        parent: Option<String>,
        name: Omittable<String>,
    }
    let sql = format!("{LEFT_SELECT} LIMIT 1");
    let budget = SqlBudget::new(10, 20_000, 20_000);
    assert!(
        bind_left::<RequiredKey>(&sql, budget)
            .unwrap_err()
            .message
            .contains("must accept NULL")
    );
    assert!(
        bind_left::<NonNullName>(&sql, budget)
            .unwrap_err()
            .message
            .contains("must accept NULL")
    );
    assert!(
        bind_left::<RequiredName>(&sql, budget)
            .unwrap_err()
            .message
            .contains("optional/redacted")
    );
    let plan = bind_left::<NullableOutput>(&sql, budget).unwrap();
    assert_eq!(plan.join().unwrap().kind, flower_sql::JoinKind::Left);
    let explain = plan.explain();
    let join = explain.as_object().unwrap()["join"].as_object().unwrap();
    assert_eq!(join["kind"], Value::from("left"));
    assert_eq!(join["max_distinct_keys"], Value::Number(10.0));
    // Probing the right primary key cannot satisfy require_index on the left.
    assert!(plan.with_indexes(&[], false).is_err());
}

#[test]
fn nullable_right_objects_cannot_shadow_their_primary_key() {
    #[derive(FlowerType)]
    struct ConflictingProject {
        _key: String,
    }
    #[derive(FlowerType)]
    struct Row {
        id: Option<String>,
    }
    let bind = |right| {
        Plan::bind_join(
            "SELECT p._key AS id FROM tasks AS t LEFT JOIN projects AS p ON t.project = p._key LIMIT 1",
            source::<Task>(false),
            right,
            <()>::SCHEMA,
            Row::SCHEMA,
            SqlBudget::new(1, 2000, 2000),
        )
    };
    assert!(bind(source::<Option<Project>>(false)).is_ok());
    for conflicting in [
        source::<ConflictingProject>(false),
        source::<Option<ConflictingProject>>(false),
    ] {
        let error = bind(conflicting).unwrap_err();
        assert_eq!(error.code, SQL_INVALID);
        assert!(error.message.contains("reserves `_key`"));
    }
}

#[test]
fn nullable_left_objects_bind_the_reference_and_the_driving_index() {
    let indexed = Index {
        name: "by_owner".into(),
        fields: vec!["owner".into()],
    };
    let args = Args {
        owner: "ada".into(),
        limit: 3,
    }
    .encode()
    .unwrap();
    for kind in ["INNER", "LEFT"] {
        let select = LEFT_SELECT.replace("LEFT JOIN", &format!("{kind} JOIN"));
        let statement = format!("{select} WHERE t.owner = :owner LIMIT :limit");
        let plan = Plan::bind_join(
            &statement,
            source::<Option<Task>>(false),
            source::<Project>(true),
            Args::SCHEMA,
            NullableOutput::SCHEMA,
            SqlBudget::new(10, 20_000, 20_000),
        )
        .unwrap()
        .with_indexes(core::slice::from_ref(&indexed), false)
        .unwrap();
        assert!(matches!(
            plan.access(&args).unwrap(),
            Access::IndexEquality {
                index: "by_owner",
                ..
            }
        ));
    }
}

#[test]
fn nested_right_fields_and_tuple_elements_propagate_extension_null() {
    #[derive(FlowerType)]
    struct Nested {
        pair: (String, u32),
    }
    #[derive(FlowerType)]
    struct Outer {
        details: Nested,
    }
    #[derive(FlowerType)]
    struct Row {
        number: Option<u32>,
    }
    #[derive(FlowerType)]
    struct BadRow {
        number: u32,
    }
    let sql = "SELECT p.details.pair[1] AS number FROM tasks AS t LEFT JOIN projects AS p ON t.project = p._key ORDER BY p.details.pair[1] LIMIT 2";
    let make = |row| {
        Plan::bind_join(
            sql,
            source::<Task>(false),
            source::<Outer>(false),
            <()>::SCHEMA,
            row,
            SqlBudget::new(10, 20_000, 20_000),
        )
    };
    assert!(make(BadRow::SCHEMA).is_err());
    let plan = make(Row::SCHEMA).unwrap();
    let mut ev = plan.join_evaluator(&Value::Null, 0).unwrap();
    let task = Task {
        owner: "ada".into(),
        project: Some("p".into()),
    }
    .encode()
    .unwrap();
    let project = Outer {
        details: Nested {
            pair: ("score".into(), 7),
        },
    }
    .encode()
    .unwrap();
    ev.push_joined(Value::from("a"), &task, &Value::from("p"), &project)
        .unwrap();
    // A nonmatching pair must be extended rather than disclosing any right field.
    ev.push_joined(Value::from("z"), &task, &Value::from("other"), &project)
        .unwrap();
    let numbers = ev
        .finish()
        .unwrap()
        .into_iter()
        .map(|r| Row::decode(r).unwrap().number)
        .collect::<Vec<_>>();
    assert_eq!(numbers, [None, Some(7)]);
}

#[test]
fn unmatched_rows_consume_the_candidate_and_intermediate_budgets_before_limit() {
    let sql = format!("{LEFT_SELECT} LIMIT 1");
    let task = Task {
        owner: "ada".into(),
        project: None,
    }
    .encode()
    .unwrap();
    let args = Args {
        owner: "ada".into(),
        limit: 1,
    }
    .encode()
    .unwrap();
    for budget in [
        SqlBudget::new(1, 10_000, 10_000),
        SqlBudget::new(10, 300, 10_000),
    ] {
        let plan = bind_left::<NullableOutput>(&sql, budget).unwrap();
        let mut ev = plan.join_evaluator(&args, 0).unwrap();
        ev.push_unmatched(Value::from("a"), &task).unwrap();
        assert_eq!(
            ev.push_unmatched(Value::from("b"), &task).unwrap_err().code,
            SQL_BUDGET
        );
    }
}

#[test]
fn unknown_join_qualifier_reports_its_own_utf8_token_span() {
    let source = "FROM tasks AS t LEFT JOIN projects AS p ON t.project = p._key";
    for (projection, source, tail) in [
        ("'é bogus.id' AS text, t.bogus, bogus.id", source, ""),
        (
            "'é bogus.id' AS text, t.bogus",
            source,
            "WHERE :bogus = t.bogus AND bogus.id = p._key",
        ),
        (
            "'é bogus.id' AS text, t.bogus",
            source,
            "WHERE t.bogus IS NULL ORDER BY p.name, bogus.id",
        ),
        (
            "'é bogus.id' AS text, t.bogus",
            "FROM tasks AS t INNER JOIN projects AS p ON t.project = bogus.id",
            "",
        ),
    ] {
        let sql = format!("SELECT {projection} {source} {tail} LIMIT 1");
        let error = named_sources(&sql).unwrap_err();
        assert_eq!(error.code, SQL_INVALID);
        assert!(
            error
                .message
                .contains("unknown JOIN source qualifier `bogus`"),
            "{error:?}"
        );
        let start = sql.rfind("bogus.id").unwrap();
        let details = error.details.as_ref().unwrap().as_object().unwrap();
        assert_eq!(details["start_byte"], Value::Number(start as f64), "{sql}");
        assert_eq!(
            details["end_byte"],
            Value::Number((start + "bogus".len()) as f64),
            "{sql}"
        );
    }
}
