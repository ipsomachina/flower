extern crate alloc;

use std::collections::BTreeMap;

use flower_sdk::{FlowerType, SqlBudget, Value, error::codes, schema::v};
use flower_sql::{Access, Index, Plan, SQL_BUDGET, SQL_INVALID, WritePlan, write_collection};

#[derive(FlowerType)]
struct Task {
    project: String,
    owner: String,
    status: Option<String>,
    rank: u32,
}
#[derive(FlowerType)]
struct Params {
    project: Option<String>,
    owner: String,
}

fn budget() -> SqlBudget {
    SqlBudget::new(4, 4096, 16_384)
}

fn catalog() -> Vec<Index> {
    vec![Index {
        name: "by_project_status".into(),
        fields: vec!["project".into(), "status".into()],
    }]
}

fn bind(sql: &str) -> flower_sdk::Result<WritePlan> {
    WritePlan::bind(
        sql,
        String::SCHEMA,
        Task::SCHEMA,
        Params::SCHEMA,
        budget(),
        2,
        &catalog(),
    )
}
fn params(project: Option<&str>) -> Value {
    Params {
        project: project.map(Into::into),
        owner: "bob".into(),
    }
    .encode()
    .unwrap()
}

#[test]
fn writes_require_a_local_exact_access_and_constant_assignments() {
    for sql in [
        "UPDATE tasks SET owner = :owner",
        "UPDATE tasks SET owner = :owner WHERE project = :project",
        "UPDATE tasks SET owner = :owner WHERE _key = :owner OR owner = :owner",
        "UPDATE tasks SET owner = :owner WHERE project = :project AND status IS NULL",
        "UPDATE tasks SET owner = project WHERE _key = 'x'",
        "UPDATE tasks SET owner.first = 'a' WHERE _key = 'x'",
        "UPDATE tasks SET _key = :owner WHERE _key = 'x'",
        "UPDATE tasks SET owner = 'a', owner = 'b' WHERE _key = 'x'",
        "UPDATE tasks SET rank = -1 WHERE _key = 'x'",
        "UPDATE tasks SET rank = 1.5 WHERE _key = 'x'",
        "UPDATE tasks SET rank = 1.9999999999999999999 WHERE _key = 'x'",
        "UPDATE tasks SET owner = NULL WHERE _key = 'x'",
        "UPDATE tasks SET owner = :project WHERE _key = 'x'",
        "UPDATE tasks SET status = :missing WHERE _key = 'x'",
        "UPDATE tasks SET absent = NULL WHERE _key = 'x'",
        "UPDATE other.tasks SET owner = 'a' WHERE _key = 'x'",
        "UPDATE tasks AS t SET owner = 'a' WHERE t._key = 'x'",
        "UPDATE tasks SET owner = (SELECT owner FROM tasks LIMIT 1) WHERE _key = 'x'",
        "UPDATE tasks JOIN users SET owner = 'a' WHERE _key = 'x'",
        "UPDATE tasks SET owner = 'a' FROM users WHERE _key = 'x'",
        "UPDATE tasks SET owner = 'a' WHERE _key = 'x' LIMIT 1",
        "UPDATE tasks SET owner = 'a' WHERE _key = 'x'; SELECT owner FROM tasks LIMIT 1",
        "SELECT owner FROM tasks LIMIT 1",
    ] {
        assert_eq!(bind(sql).unwrap_err().code, SQL_INVALID, "{sql}");
    }
    let sql = "update tasks set status = null, rank = 4, owner = :owner where project = :project and _key = 'a';";
    let p = params(Some("project"));
    let plan = bind(sql).unwrap();
    assert_eq!(write_collection(sql).unwrap(), "tasks");
    assert_eq!(
        plan.access(&p).unwrap(),
        Access::PrimaryKey(&Value::from("a"))
    );
    assert_eq!(
        plan.assignments(&p).unwrap(),
        [
            ("status", &Value::Null),
            ("rank", &Value::Number(4.0)),
            ("owner", &Value::from("bob"))
        ]
    );
    assert!(flower_sql::collection(sql).is_err());
    assert!(Plan::bind_dynamic(sql, String::SCHEMA, Task::SCHEMA, &p, budget(), false).is_err());
}

#[test]
fn complete_index_equality_and_null_follow_read_predicates() {
    let plan =
        bind("UPDATE tasks SET project = :owner WHERE status = 'open' AND :project = project")
            .unwrap();
    let p = params(Some("alpha"));
    let Access::IndexEquality { index, components } = plan.access(&p).unwrap() else {
        panic!()
    };
    assert_eq!(index, "by_project_status");
    assert_eq!(components, [&Value::from("alpha"), &Value::from("open")]);
    assert_eq!(plan.access(&params(None)).unwrap(), Access::Empty);
    let mut selector = plan.selector(&p, 128).unwrap();
    let key = Value::from("x");
    let mut shown = BTreeMap::from([
        ("project".into(), Value::from("alpha")),
        ("status".into(), Value::from("open")),
    ]);
    assert!(
        selector
            .matches(&key, &Value::Object(shown.clone()))
            .unwrap()
    );
    shown.remove("status");
    assert!(
        !selector
            .matches(&key, &Value::Object(shown.clone()))
            .unwrap()
    );
    shown.insert("status".into(), Value::Null);
    assert!(!selector.matches(&key, &Value::Object(shown)).unwrap());
    let info = plan.explain();
    assert_eq!(info.as_object().unwrap()["max_targets"], Value::Number(2.0));
    assert_eq!(
        info.as_object().unwrap()["access"],
        Value::from("index_equality")
    );
}

#[test]
fn invalid_arguments_are_rejected_before_target_access() {
    let plan = bind("UPDATE tasks SET owner = :owner WHERE _key = :project").unwrap();
    for invalid in [
        Value::Null,
        Value::Object(BTreeMap::new()),
        Value::Object(BTreeMap::from([
            ("owner".into(), Value::Number(1.0)),
            ("project".into(), Value::Null),
        ])),
        Value::Object(BTreeMap::from([
            ("owner".into(), Value::from("")),
            ("project".into(), Value::Null),
            ("extra".into(), Value::Null),
        ])),
    ] {
        assert_eq!(
            plan.access(&invalid).unwrap_err().code,
            codes::INVALID_ARGUMENT
        );
    }
    let sql = "UPDATE tasks SET rank = 0 WHERE _key = 'a'";
    for cap in [0, 5] {
        assert!(
            WritePlan::bind(
                sql,
                String::SCHEMA,
                Task::SCHEMA,
                Params::SCHEMA,
                budget(),
                cap,
                &[]
            )
            .is_err()
        );
    }
}

#[test]
fn targets_and_postimage_amplification_are_bounded_before_copy() {
    let plan = bind("UPDATE tasks SET owner = :owner WHERE _key = :project").unwrap();
    let p = params(Some("a"));
    let mut selector = plan.selector(&p, 128).unwrap();
    selector.retain_target(&Value::from("a")).unwrap();
    selector.retain_target(&Value::from("b")).unwrap();
    let err = selector.retain_target(&Value::from("c")).unwrap_err();
    assert_eq!(err.code, SQL_BUDGET);
    assert_eq!(
        err.details.unwrap().as_object().unwrap()["budget"],
        Value::from("targets")
    );
    let mut selector = plan.selector(&p, 128).unwrap();
    let row = Value::Object(BTreeMap::new());
    let arg = Value::from("x".repeat(2200));
    let before = selector.work();
    assert_eq!(
        selector
            .charge_update(&row, &[("owner", &arg), ("status", &arg)])
            .unwrap_err()
            .code,
        SQL_BUDGET
    );
    assert!(selector.work() > before);
    let mut selector = plan.selector(&p, 128).unwrap();
    selector.limit_work(1);
    assert_eq!(
        selector.matches(&Value::from("a"), &row).unwrap_err().code,
        SQL_BUDGET
    );
}

#[test]
fn postimage_meter_stops_at_the_first_oversized_assignment() {
    let plan = bind("UPDATE tasks SET owner = :owner WHERE _key = :project").unwrap();
    let p = params(Some("a"));
    let row = Value::Object(BTreeMap::new());
    let large = Value::Array(vec![Value::Null; 4096]);
    let debit = |values: &[(&str, &Value)]| {
        let mut selector = plan.selector(&p, 0).unwrap();
        let err = selector.charge_update(&row, values).unwrap_err();
        assert_eq!(
            err.details.unwrap().as_object().unwrap()["budget"],
            Value::from("bytes")
        );
        selector.work()
    };
    assert_eq!(
        debit(&[("a", &large)]),
        debit(&[("a", &large), ("b", &large), ("c", &large)])
    );
}

#[test]
fn pattern_constraints_cover_literals_and_nested_parameters() {
    const ID: flower_sdk::schema::Schema = v::string().pattern("^[A-Z]{2}$").build();
    const IDS: flower_sdk::schema::Schema = v::array(&ID);
    const TASK: flower_sdk::schema::Schema =
        v::object(&[v::field("code", ID), v::field("ids", IDS)]);
    const ARGS: flower_sdk::schema::Schema = v::object(&[v::field("ids", IDS)]);
    let bind = |sql| WritePlan::bind(sql, String::SCHEMA, TASK, ARGS, budget(), 1, &[]);
    assert!(bind("UPDATE tasks SET code = 'x' WHERE _key = 'a'").is_err());
    let plan = bind("UPDATE tasks SET code = 'XY', ids = :ids WHERE _key = 'a'").unwrap();
    for (id, valid) in [("US", true), ("a1", false)] {
        let p = Value::Object(BTreeMap::from([(
            "ids".into(),
            Value::Array(vec![Value::from(id)]),
        )]));
        assert_eq!(plan.access(&p).is_ok(), valid);
    }
}

#[test]
fn numeric_write_access_covers_historical_keys_and_index_values() {
    const INT: flower_sdk::schema::Schema = v::int().build();
    const NUM: flower_sdk::schema::Schema = v::number().build();
    const POS: flower_sdk::schema::Schema = v::number().min(1.0).build();
    const TASK: flower_sdk::schema::Schema =
        v::object(&[v::field("rank", NUM), v::field("project", String::SCHEMA)]);
    const ARGS: flower_sdk::schema::Schema = v::object(&[v::field("n", NUM), v::field("pos", POS)]);
    let indexes = [
        Index {
            name: "by_rank".into(),
            fields: vec!["rank".into()],
        },
        Index {
            name: "by_project".into(),
            fields: vec!["project".into()],
        },
    ];
    let bind = |pred: &str| {
        WritePlan::bind(
            &format!("UPDATE tasks SET rank = 0 WHERE {pred}"),
            INT,
            TASK,
            ARGS,
            budget(),
            1,
            &indexes,
        )
    };
    for pred in [
        "_key = -0",
        "_key = 0",
        "_key = -1",
        "_key = :pos",
        "rank = :n",
        "_key = :n",
        "rank = -0.0",
    ] {
        assert!(bind(pred).is_err(), "{pred}");
    }
    for pred in ["rank = :n AND rank = 2", "_key = NULL", "rank = :pos"] {
        assert!(bind(pred).is_ok(), "{pred}");
    }
    let p = bind("_key = 0 AND project = 'p'").unwrap();
    assert_eq!(
        p.explain().as_object().unwrap()["index"],
        Value::from("by_project")
    );
    const TUPLE: flower_sdk::schema::Schema = v::tuple(&[INT, String::SCHEMA]);
    const TUPLE_PARAMS: flower_sdk::schema::Schema = v::object(&[v::field("tuple", TUPLE)]);
    assert!(
        WritePlan::bind(
            "UPDATE tasks SET rank = 0 WHERE _key = :tuple",
            TUPLE,
            TASK,
            TUPLE_PARAMS,
            budget(),
            1,
            &[]
        )
        .is_err()
    );
    for key in [NUM, POS] {
        assert!(
            WritePlan::bind(
                "UPDATE tasks SET rank = 0 WHERE _key = :pos",
                key,
                TASK,
                ARGS,
                budget(),
                1,
                &[]
            )
            .is_err()
        );
    }
    const FLOAT_TUPLE: flower_sdk::schema::Schema = v::tuple(&[POS, String::SCHEMA]);
    const FLOAT_TUPLE_PARAMS: flower_sdk::schema::Schema =
        v::object(&[v::field("tuple", FLOAT_TUPLE)]);
    assert!(
        WritePlan::bind(
            "UPDATE tasks SET rank = 0 WHERE _key = :tuple",
            FLOAT_TUPLE,
            TASK,
            FLOAT_TUPLE_PARAMS,
            budget(),
            1,
            &[]
        )
        .is_err()
    );
    // Redeploying from a signed to a positive field keeps old +/-0 entries.
    // Only the input domain can prove that a secondary lookup excludes zero.
    const POSITIVE_TASK: flower_sdk::schema::Schema =
        v::object(&[v::field("rank", POS), v::field("project", String::SCHEMA)]);
    let narrowed = |pred: &str| {
        WritePlan::bind(
            &format!("DELETE FROM tasks WHERE {pred}"),
            v::int().min(1).build(),
            POSITIVE_TASK,
            ARGS,
            budget(),
            1,
            &indexes,
        )
    };
    for pred in [
        "_key = :n",
        "_key = 2",
        "rank = :n",
        "rank = 0",
        "rank = -0",
    ] {
        assert!(narrowed(pred).is_err(), "{pred}");
    }
    let p = narrowed("rank = :n AND project = 'p'").unwrap();
    assert_eq!(
        p.explain().as_object().unwrap()["index"],
        Value::from("by_project")
    );
    assert!(narrowed("rank = :pos").is_ok());
    assert!(narrowed("rank = -1").is_ok()); // Historical data may still match.
    assert!(narrowed("_key = NULL").is_ok());
}

#[test]
fn delete_requires_a_proven_exact_where_and_never_binds_as_a_read() {
    for sql in [
        "DELETE tasks WHERE _key = 'x'",
        "DELETE FROM tasks",
        "DELETE FROM tasks WHERE project = :project",
        "DELETE FROM tasks WHERE project = :project OR status = 'open'",
        "DELETE FROM tasks WHERE _key = 42",
        "DELETE FROM tasks WHERE _key = :unknown",
        "DELETE FROM mod.tasks WHERE _key = 'x'",
        "DELETE FROM tasks t WHERE t._key = 'x'",
        "DELETE FROM tasks USING projects WHERE project = projects._key",
        "DELETE FROM tasks JOIN projects ON project = _key WHERE _key = 'x'",
        "DELETE FROM tasks WHERE _key = (SELECT owner FROM tasks LIMIT 1)",
        "DELETE FROM tasks WHERE _key = 'x' LIMIT 1",
        "DELETE FROM tasks WHERE _key = 'x' RETURNING _key",
        "DELETE FROM tasks WHERE _key = 'a'; DELETE FROM tasks WHERE _key = 'b'",
    ] {
        assert_eq!(bind(sql).unwrap_err().code, SQL_INVALID, "{sql}");
    }
    let sql = "delete from tasks where status = 'open' and :project = project;";
    let plan = bind(sql).unwrap();
    let p = params(Some("work"));
    assert_eq!(write_collection(sql).unwrap(), "tasks");
    assert_eq!(plan.operation(), flower_sql::WriteOperation::Delete);
    assert!(plan.assignments(&p).unwrap().is_empty());
    assert_eq!(
        plan.explain().as_object().unwrap()["operation"],
        Value::from("delete")
    );
    assert_eq!(
        plan.explain().as_object().unwrap()["index"],
        Value::from("by_project_status")
    );
    assert_eq!(
        plan.access(&p).unwrap(),
        Access::IndexEquality {
            index: "by_project_status",
            components: vec![&Value::from("work"), &Value::from("open")]
        }
    );
    assert_eq!(plan.access(&params(None)).unwrap(), Access::Empty);
    assert!(plan.access(&Value::Null).is_err());
    assert!(flower_sql::collection(sql).is_err());
    assert!(Plan::bind_dynamic(sql, String::SCHEMA, Task::SCHEMA, &p, budget(), false).is_err());
}

#[test]
fn deletes_on_keys_admit_scalar_values_and_bound_the_retained_image() {
    let point = |sql| {
        WritePlan::bind(
            sql,
            String::SCHEMA,
            String::SCHEMA,
            <()>::SCHEMA,
            budget(),
            1,
            &[],
        )
    };
    let plan = point("DELETE FROM markers WHERE _key = 'a'").unwrap();
    assert_eq!(
        plan.access(&Value::Null).unwrap(),
        Access::PrimaryKey(&Value::from("a"))
    );
    assert_eq!(
        point("DELETE FROM markers WHERE _key = NULL")
            .unwrap()
            .access(&Value::Null)
            .unwrap(),
        Access::Empty
    );
    assert!(point("DELETE FROM markers WHERE field = 'x'").is_err());
    assert!(point("UPDATE markers SET content = 'x' WHERE _key = 'a'").is_err());
    let mut selector = plan.selector(&Value::Null, 0).unwrap();
    let value = Value::from("marker");
    assert!(selector.matches(&Value::from("a"), &value).unwrap());
    assert!(!selector.matches(&Value::from("b"), &value).unwrap());
    let before = selector.work();
    assert_eq!(
        selector
            .charge_delete(&Value::from("x".repeat(4096)))
            .unwrap_err()
            .code,
        SQL_BUDGET
    );
    assert!(selector.work() > before);
}

#[test]
fn nullable_objects_cannot_shadow_the_synthetic_key_in_delete() {
    const OBJECT: flower_sdk::schema::Schema = v::object(&[v::field("_key", String::SCHEMA)]);
    let plan = WritePlan::bind(
        "DELETE FROM tasks WHERE _key = 'a'",
        String::SCHEMA,
        v::nullable(&OBJECT),
        <()>::SCHEMA,
        budget(),
        1,
        &[],
    );
    assert_eq!(plan.unwrap_err().code, SQL_INVALID);
}

#[test]
fn write_binding_rejects_one_index_name_for_different_component_lists() {
    let index = |fields: &[&str]| Index {
        name: "by_group".into(),
        fields: fields.iter().map(|name| (*name).into()).collect(),
    };
    let bind = |indexes: &[Index]| {
        WritePlan::bind(
            "UPDATE tasks SET owner = 'new' WHERE project = 'p'",
            String::SCHEMA,
            Task::SCHEMA,
            <()>::SCHEMA,
            budget(),
            1,
            indexes,
        )
    };
    for fields in [vec!["status"], vec!["owner", "status"]] {
        assert_eq!(
            bind(&[index(&fields), index(&["project"])])
                .unwrap_err()
                .code,
            SQL_INVALID
        );
        assert_eq!(
            bind(&[index(&["project"]), index(&fields)])
                .unwrap_err()
                .code,
            SQL_INVALID
        );
    }
    assert!(bind(&[index(&["project"]), index(&["project"])]).is_ok());
}

#[test]
fn a_null_key_or_complete_index_equality_matches_nothing_for_noncanonical_types() {
    use flower_sdk::schema::Schema;
    const ROW: Schema = v::object(&[
        v::field("amount", Schema::DecimalU64),
        v::field("owner", String::SCHEMA),
    ]);
    const ARGS: Schema = v::object(&[v::field("nil", Schema::Null)]);
    let indexes = [Index {
        name: "by_owner_amount".into(),
        fields: vec!["owner".into(), "amount".into()],
    }];
    let bind = |pred: &str| {
        WritePlan::bind(
            &format!("DELETE FROM tasks WHERE {pred}"),
            Schema::DecimalU64,
            ROW,
            ARGS,
            budget(),
            1,
            &indexes,
        )
    };
    let args = Value::Object(BTreeMap::from([("nil".into(), Value::Null)]));
    for pred in [
        "_key = NULL",
        ":nil = _key",
        "owner = 'p' AND amount = NULL",
    ] {
        assert_eq!(
            bind(pred).unwrap().access(&args).unwrap(),
            Access::Empty,
            "{pred}"
        );
    }
    assert!(bind("amount = NULL").is_err()); // Incomplete composite.
}

#[test]
fn a_redeployed_null_column_cannot_grant_byte_equality_to_its_parameter() {
    use flower_sdk::schema::{Schema, v};

    const ROW: Schema = v::object(&[
        v::field("changed", Schema::Null),
        v::field("project", String::SCHEMA),
    ]);
    const DECIMAL: Schema = v::object(&[v::field("match", Schema::DecimalU64)]);
    const JSON: Schema = v::object(&[v::field("match", Schema::Json)]);
    let indexes = [
        Index {
            name: "by_changed".into(),
            fields: vec!["changed".into()],
        },
        Index {
            name: "by_project".into(),
            fields: vec!["project".into()],
        },
    ];
    for (schema, needle, historical) in [
        (DECIMAL, Value::from("7"), Value::from("007")),
        (
            JSON,
            Value::Array(vec![Value::Number(0.0)]),
            Value::Array(vec![Value::Number(-0.0)]),
        ),
    ] {
        // Legacy index components use these distinct canonical encodings.
        assert_ne!(
            needle.canonical_json().unwrap(),
            historical.canonical_json().unwrap()
        );
        let params = Value::Object(BTreeMap::from([("match".into(), needle)]));
        let old_row = Value::Object(BTreeMap::from([
            ("changed".into(), historical),
            ("project".into(), Value::from("p")),
        ]));
        let bind = |pred: &str| {
            WritePlan::bind(
                &format!("DELETE FROM tasks WHERE {pred}"),
                Schema::Null,
                ROW,
                schema,
                budget(),
                1,
                &indexes,
            )
        };
        for comparison in ["changed = :match", ":match = changed"] {
            // Records written before a schema change keep their original values.
            let fallback = bind(&format!("{comparison} AND project = 'p'")).unwrap();
            assert!(
                fallback
                    .selector(&params, 0)
                    .unwrap()
                    .matches(&Value::Null, &old_row)
                    .unwrap()
            );
            assert_eq!(
                fallback.explain().as_object().unwrap()["index"],
                Value::from("by_project")
            );
            assert!(bind(comparison).is_err());
        }
        assert!(bind("_key = :match").is_err());
    }
}

#[test]
fn nullable_unit_after_redeployment_uses_the_other_operands_comparison_type() {
    use flower_sdk::schema::Schema;

    const OLD: Schema = v::object(&[v::field("amount", Schema::DecimalU64)]);
    const CURRENT: Schema = v::object(&[v::field("amount", Option::<()>::SCHEMA)]);
    const PARAMS: Schema = v::object(&[v::field("n", Schema::DecimalU64)]);
    let row = |amount| Value::Object(BTreeMap::from([("amount".into(), amount)]));
    let args = Value::Object(BTreeMap::from([("n".into(), Value::from("7"))]));
    let key = Value::from("a");
    for (old_value, comparisons) in [
        ("007", ["amount = :n", ":n = amount"]),
        ("10", ["amount > :n", ":n < amount"]),
    ] {
        let old_row = row(Value::from(old_value));
        assert!(OLD.is(&old_row));
        for comparison in comparisons {
            let plan = WritePlan::bind(
                &format!("DELETE FROM tasks WHERE _key = 'a' AND {comparison}"),
                String::SCHEMA,
                CURRENT,
                PARAMS,
                budget(),
                1,
                &[],
            )
            .unwrap();
            assert_eq!(plan.access(&args).unwrap(), Access::PrimaryKey(&key));
            let mut rows = plan.selector(&args, 0).unwrap();
            assert!(rows.matches(&key, &old_row).unwrap(), "{comparison}");
            assert!(!rows.matches(&key, &row(Value::Null)).unwrap());
        }
    }
}
