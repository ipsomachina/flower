extern crate alloc;

use flower_sdk::{
    FlowerType, SqlBudget, Value,
    typed::{DecimalI64, Omittable},
};
use flower_sql::{Access, Index, Plan};

#[derive(FlowerType)]
struct Record {
    owner: String,
    status: Option<String>,
    money: DecimalI64,
}
#[derive(FlowerType)]
struct Params {
    id: String,
    owner: Option<String>,
    min: DecimalI64,
}
#[derive(FlowerType)]
struct Row {
    id: String,
    owner: Omittable<String>,
}
fn params(owner: Option<&str>) -> Value {
    Params {
        id: "id".into(),
        owner: owner.map(Into::into),
        min: DecimalI64(7),
    }
    .encode()
    .unwrap()
}
fn bind(predicate: &str) -> Plan {
    Plan::bind(
        &format!("SELECT _key AS id, owner FROM items WHERE {predicate} LIMIT 5"),
        String::SCHEMA,
        Record::SCHEMA,
        Params::SCHEMA,
        Row::SCHEMA,
        SqlBudget::scan(5, 10_000, 100_000),
        true,
    )
    .unwrap()
}
fn index(name: &str, fields: &[&str]) -> Index {
    Index {
        name: name.into(),
        fields: fields.iter().map(|f| (*f).into()).collect(),
    }
}

#[test]
fn only_required_equalities_select_primary_keys() {
    for predicate in [
        "_key = :id",
        ":id = _key AND owner = :owner",
        "(owner = :owner OR status = 'open') AND _key = :id",
    ] {
        let plan = bind(predicate).with_indexes(&[], false).unwrap();
        let p = params(Some("ada"));
        assert_eq!(
            plan.access(&p).unwrap(),
            Access::PrimaryKey(p.as_object().unwrap().get("id").unwrap())
        );
        assert_eq!(
            plan.explain().as_object().unwrap()["candidate_bound"],
            Value::Number(1.0)
        );
    }
    for predicate in [
        "_key = :id OR owner = :owner",
        "NOT _key = :id",
        "_key >= :id",
        "owner = _key",
    ] {
        assert!(
            bind(predicate).with_indexes(&[], false).is_err(),
            "{predicate}"
        );
        assert_eq!(
            bind(predicate)
                .with_indexes(&[], true)
                .unwrap()
                .access(&params(None))
                .unwrap(),
            Access::CollectionScan
        );
    }
}

#[test]
fn every_index_component_needs_an_exact_required_equality() {
    let catalog = [index("owner_status", &["owner", "status"])];
    assert!(
        bind("owner = :owner")
            .with_indexes(&catalog, false)
            .is_err()
    );
    let plan = bind("status = 'open' AND :owner = owner")
        .with_indexes(&catalog, false)
        .unwrap();
    let p = params(Some("ada"));
    let Access::IndexEquality { index, components } = plan.access(&p).unwrap() else {
        panic!()
    };
    assert_eq!(index, "owner_status");
    assert_eq!(
        components.into_iter().cloned().collect::<Vec<_>>(),
        [Value::from("ada"), Value::from("open")]
    );
    assert_eq!(plan.access(&params(None)).unwrap(), Access::Empty);
    assert_eq!(
        plan.explain().as_object().unwrap()["input_bound_proven"],
        Value::Bool(false)
    );
}

#[test]
fn decimal_byte_aliases_never_use_a_legacy_equality_index() {
    assert!(
        bind("money = :min")
            .with_indexes(&[index("money", &["money"])], false)
            .is_err()
    );
    #[derive(FlowerType)]
    struct KeyRow {
        id: DecimalI64,
    }
    #[derive(FlowerType)]
    struct KeyParam {
        id: DecimalI64,
    }
    let plan = Plan::bind(
        "SELECT _key AS id FROM items WHERE _key = :id LIMIT 5",
        DecimalI64::SCHEMA,
        Record::SCHEMA,
        KeyParam::SCHEMA,
        KeyRow::SCHEMA,
        SqlBudget::scan(5, 10_000, 100_000),
        false,
    )
    .unwrap();
    assert!(plan.with_indexes(&[], false).is_err());
}

#[test]
fn index_choice_is_catalog_order_independent_and_primary_keys_win() {
    let a = index("a_owner", &["owner"]);
    let z = index("z_owner", &["owner"]);
    let p = params(Some("ada"));
    let first = bind("owner = :owner")
        .with_indexes(&[z.clone(), a.clone()], false)
        .unwrap();
    let second = bind("owner = :owner")
        .with_indexes(&[a.clone(), z], false)
        .unwrap();
    assert_eq!(first, second);
    assert_eq!(
        first.explain().as_object().unwrap()["index"],
        Value::from("a_owner")
    );
    assert!(!first.explain().canonical_json().unwrap().contains("ada"));
    let point = bind("owner = :owner AND _key = :id")
        .with_indexes(&[a], false)
        .unwrap();
    assert!(matches!(point.access(&p).unwrap(), Access::PrimaryKey(_)));
}

#[test]
fn parameter_contracts_and_byte_limits_apply_before_access_binding() {
    let plan = bind("owner = :owner")
        .with_indexes(&[index("owner", &["owner"])], false)
        .unwrap();
    assert!(plan.access(&Value::Null).is_err());
    assert!(plan.access(&params(Some(&"x".repeat(10_000)))).is_err());
    let plan = bind("_key = NULL").with_indexes(&[], false).unwrap();
    assert_eq!(plan.access(&params(None)).unwrap(), Access::Empty);
}

#[test]
fn signed_zero_selectors_keep_indexes_and_explain_physical_probes() {
    use flower_sdk::schema::{Schema, v};

    #[derive(FlowerType)]
    struct Scores {
        a: f64,
        b: f64,
        project: String,
    }
    const PARAMS: Schema = Schema::Object {
        fields: &[
            v::field("any", f64::SCHEMA),
            v::field(
                "positive",
                Schema::Int {
                    min: Some(1.0),
                    max: None,
                },
            ),
            v::field("pair", <(f64, (f64, f64))>::SCHEMA),
        ],
    };
    #[derive(FlowerType)]
    struct Output {
        project: String,
    }
    let budget = SqlBudget::new(3, 10_000, 10_000);
    let bind = |key, predicate: &str, budget| {
        Plan::bind(
            &format!("SELECT project FROM items WHERE {predicate} LIMIT 2"),
            key,
            Scores::SCHEMA,
            PARAMS,
            Output::SCHEMA,
            budget,
            false,
        )
        .unwrap()
        .with_indexes(&[index("scores", &["a", "b"])], false)
        .unwrap()
    };
    for (selector, probes) in [(":any", 2.), (":positive", 1.), ("0", 2.), ("3", 1.)] {
        let predicate = format!("_key = {selector}");
        let plan = bind(f64::SCHEMA, predicate.as_str(), budget);
        let info = plan.explain();
        let info = info.as_object().unwrap();
        assert_eq!(info["access"], Value::from("primary_key_lookup"));
        assert_eq!(info["max_record_probes"], Value::Number(probes));
        assert_eq!(info["candidate_bound"], Value::Number(probes));
        assert_eq!(info["overflow_probe"], Value::Number(0.));
    }
    for (a, b, seeks) in [(":any", "0", 4.), (":positive", "0", 2.), ("4", "3", 1.)] {
        let predicate = format!("a = {a} AND b = {b}");
        let plan = bind(f64::SCHEMA, predicate.as_str(), budget);
        let info = plan.explain();
        let info = info.as_object().unwrap();
        assert_eq!(info["access"], Value::from("index_equality"));
        assert_eq!(info["max_index_seeks"], Value::Number(seeks));
        assert_eq!(info["max_record_probes"], Value::Number(3.));
    }
    let key = <(f64, (f64, f64))>::SCHEMA;
    for (budget, probes) in [
        (budget, 8.),
        (SqlBudget::new(3, 5, 10_000), 5.),
        (SqlBudget::new(3, 10_000, 6), 6.),
    ] {
        let plan = Plan::bind_join(
            "SELECT t.project FROM items AS t LEFT JOIN projects AS p ON t.project = p._key WHERE t._key = :pair LIMIT 2",
            flower_sql::SourceSchema { key, value: Scores::SCHEMA, redactable: false },
            flower_sql::SourceSchema { key: String::SCHEMA, value: Scores::SCHEMA, redactable: false },
            PARAMS, Output::SCHEMA, budget,
        ).unwrap().with_indexes(&[], false).unwrap();
        let info = plan.explain();
        let info = info.as_object().unwrap();
        assert_eq!(info["candidate_bound"], Value::Number(probes));
        assert_eq!(info["overflow_probe"], Value::Number(1.));
        assert_eq!(
            info["join"].as_object().unwrap()["max_record_probes"],
            Value::Number(3.)
        );
        assert_eq!(info["max_record_probes"], Value::Number(probes + 3.));
    }
}

#[test]
fn signed_zero_key_ties_have_a_total_order_for_scalars_and_tuples() {
    use flower_sdk::schema::{Schema, v};
    const ROW: Schema = Schema::Object {
        fields: &[v::field("id", Schema::Json)],
    };
    let params = Value::Null;
    let tuple = |a, b| Value::Array(vec![Value::Number(a), Value::Number(b)]);
    for (schema, keys) in [
        (f64::SCHEMA, vec![Value::Number(0.), Value::Number(-0.)]),
        (
            <(f64, f64)>::SCHEMA,
            vec![
                tuple(0., -0.),
                tuple(-0., 0.),
                tuple(0., 0.),
                tuple(-0., -0.),
            ],
        ),
    ] {
        let plan = Plan::bind(
            "SELECT _key AS id FROM items LIMIT 8",
            schema,
            <()>::SCHEMA,
            <()>::SCHEMA,
            ROW,
            SqlBudget::new(10, 10_000, 100_000),
            false,
        )
        .unwrap();
        let mut expected = keys
            .iter()
            .map(|k| k.canonical_json().unwrap())
            .collect::<Vec<_>>();
        expected.sort();
        for reverse in [false, true] {
            let mut input = keys.clone();
            if reverse {
                input.reverse();
            }
            let mut eval = plan.evaluator(&params, 0).unwrap();
            for key in input {
                eval.push(key, Value::Null).unwrap();
            }
            let actual: Vec<_> = eval
                .finish()
                .unwrap()
                .iter()
                .map(|row| row.as_object().unwrap()["id"].canonical_json().unwrap())
                .collect();
            assert_eq!(actual, expected);
        }
    }
}

#[test]
fn generic_selectors_cover_legacy_rows_and_their_signed_zero_probes() {
    use flower_sdk::schema::{Schema, v};

    #[derive(FlowerType)]
    struct Current {
        formerly_numeric: (),
    }
    #[derive(FlowerType)]
    struct Output {
        present: bool,
    }
    #[derive(FlowerType)]
    struct Pair {
        a: f64,
        b: f64,
    }
    const JSON: Schema = v::object(&[v::field("arg", Value::SCHEMA)]);
    const NUMBERS: Schema = v::object(&[v::field("arg", Vec::<f64>::SCHEMA)]);
    const PAIR: Schema = v::object(&[v::field("arg", Pair::SCHEMA)]);
    const TEXT: Schema = v::object(&[v::field("arg", Vec::<String>::SCHEMA)]);
    let budget = SqlBudget::new(8, 20_000, 40_000);
    let cap = f64::from(budget.bytes.min(budget.work));
    let array = |n| Value::Array(vec![Value::Number(n); 2]);
    let pair = |n| Pair { a: n, b: n }.encode().unwrap();
    let text = Value::Array(vec![Value::from("old")]);
    let catalog = [index("by_old", &["formerly_numeric"])];
    for (schema, selector, stored, bound) in [
        (JSON, array(0.0), array(-0.0), cap),
        (NUMBERS, array(0.0), array(-0.0), cap),
        (PAIR, pair(0.0), pair(-0.0), 4.0),
        (TEXT, text.clone(), text, 1.0),
    ] {
        let args = Value::Object([("arg".into(), selector.clone())].into());
        for (field, key_schema, key) in [
            ("formerly_numeric", String::SCHEMA, Value::from("id")),
            ("_key", <()>::SCHEMA, stored.clone()),
        ] {
            let plan = Plan::bind(
                &format!("SELECT TRUE AS present FROM items WHERE {field} = :arg LIMIT 1"),
                key_schema,
                Current::SCHEMA,
                schema,
                Output::SCHEMA,
                budget,
                false,
            )
            .unwrap()
            .with_indexes(&catalog, false)
            .unwrap();
            let explain = plan.explain();
            let info = explain.as_object().unwrap();
            match plan.access(&args).unwrap() {
                Access::PrimaryKey(value) => {
                    assert_eq!(field, "_key");
                    assert_eq!(value, &selector);
                    assert_eq!(info["max_record_probes"], Value::Number(bound));
                    assert_eq!(info["candidate_bound"], Value::Number(bound));
                }
                Access::IndexEquality { index, components } => {
                    assert_eq!(field, "formerly_numeric");
                    assert_eq!(index, "by_old");
                    assert_eq!(components, [&selector]);
                    assert_eq!(info["max_index_seeks"], Value::Number(bound));
                }
                other => panic!("expected a storage lookup for legacy rows, got {other:?}"),
            }
            // Redeployment leaves the stored value intact, even though the
            // current schema declares the source field (or key) to be NULL.
            let row = Value::Object([("formerly_numeric".into(), stored.clone())].into());
            let mut evaluator = plan.evaluator(&args, 0).unwrap();
            evaluator.push(key, row).unwrap();
            assert_eq!(evaluator.finish().unwrap().len(), 1);
        }
    }
}

#[test]
fn legacy_decimal_comparisons_choose_only_complete_access_paths() {
    use flower_sdk::schema::{Schema, v};
    use flower_sdk::typed::DecimalU64;

    #[derive(FlowerType)]
    struct Current {
        old: (),
        wrapped: Option<()>,
        owner: String,
    }
    const OUTPUT: Schema = v::object(&[v::field("present", Schema::Boolean)]);
    const SIGNED: Schema = v::object(&[v::field("arg", DecimalI64::SCHEMA)]);
    const UNSIGNED: Schema = v::object(&[v::field("arg", DecimalU64::SCHEMA)]);
    const PAIR: Schema = v::object(&[v::field("arg", <(String, Option<DecimalI64>)>::SCHEMA)]);
    let pair = |n: &str| Value::Array(vec![Value::from("a"), Value::from(n)]);
    let value = |n: &str| Value::from(n);
    for (schema, stored, selector) in [
        (SIGNED, value("07"), value("7")),
        (UNSIGNED, value("07"), value("7")),
        (PAIR, pair("07"), pair("7")),
    ] {
        let args = Value::Object([("arg".into(), selector)].into());
        for (field, key_schema, key) in [
            ("old", String::SCHEMA, value("id")),
            ("wrapped", String::SCHEMA, value("id")),
            ("_key", <()>::SCHEMA, stored.clone()),
            ("_key", Option::<()>::SCHEMA, stored.clone()),
        ] {
            let catalog = [index("a_old", &[field]), index("by_owner", &["owner"])];
            let bind = |condition: &str| {
                Plan::bind(
                    &format!("SELECT TRUE AS present FROM items WHERE {condition} LIMIT 1"),
                    key_schema,
                    Current::SCHEMA,
                    schema,
                    OUTPUT,
                    SqlBudget::new(8, 10_000, 20_000),
                    false,
                )
                .unwrap()
            };
            for condition in [format!("{field} = :arg"), format!(":arg = {field}")] {
                assert!(bind(&condition).with_indexes(&catalog, false).is_err());
                let plan = bind(&condition).with_indexes(&catalog, true).unwrap();
                assert_eq!(plan.access(&args).unwrap(), Access::CollectionScan);
                let mut eval = plan.evaluator(&args, 0).unwrap();
                let row = Value::Object(
                    [
                        ("old".into(), stored.clone()),
                        ("wrapped".into(), stored.clone()),
                        ("owner".into(), value("ada")),
                    ]
                    .into(),
                );
                eval.push(key.clone(), row).unwrap();
                assert_eq!(eval.finish().unwrap().len(), 1);
                let plan = bind(&format!("{condition} AND owner = 'ada'"))
                    .with_indexes(&catalog, false)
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
        let condition = "old = :arg AND old = '07'";
        let plan = Plan::bind(
            &format!("SELECT TRUE AS present FROM items WHERE {condition} LIMIT 1"),
            String::SCHEMA,
            Current::SCHEMA,
            schema,
            OUTPUT,
            SqlBudget::new(8, 10_000, 20_000),
            false,
        )
        .unwrap()
        .with_indexes(&[index("by_old", &["old"])], false)
        .unwrap();
        assert_eq!(
            plan.access(&args).unwrap(),
            Access::IndexEquality {
                index: "by_old",
                components: vec![&value("07")],
            }
        );
    }
}
