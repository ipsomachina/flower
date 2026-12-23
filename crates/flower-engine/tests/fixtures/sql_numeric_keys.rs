//! Numeric primary-key equality through the guest ABI, compared with a collection scan.
use super::{Fixture, MutationOptions, NativeRuntime, Value, app, dynamic_args, empty, ids};
use flower_engine::{engine::Engine, storage::GroupStore};
use flower_sdk::{
    CollectionRef, ReadCtx, SqlBudget, SqlEndpoint, SqlQuery,
    access::{Operand, Policy, Rule},
    prelude::*,
    typed::{DecimalI64, DecimalU64},
};

#[derive(FlowerType)]
pub struct Reading {
    label: String,
    visible: bool,
}

fn policy() -> Policy {
    Policy::new()
        .read(Operand::row(&["visible"]).eq(Operand::literal(true)))
        .write(Rule::allow())
}

#[collection(name = "readings", key = f64, value = Reading, access = policy)]
pub struct Readings;
#[collection(name = "pairs", key = (f64, f64), value = Reading)]
pub struct Pairs;
#[collection(name = "integers", key = i64, value = Reading)]
pub struct Integers;
#[collection(name = "signed", key = DecimalI64, value = Reading)]
pub struct Signed;
#[collection(name = "unsigned", key = DecimalU64, value = Reading)]
pub struct Unsigned;

#[derive(FlowerType)]
pub struct Selector {
    key: f64,
}

#[derive(FlowerType)]
pub struct Label {
    id: Omittable<String>,
}

const BUDGET: SqlBudget = SqlBudget::scan(64, 100_000, 100_000);
const QUERY: &str = "SELECT label AS id FROM readings WHERE _key = :key ORDER BY label LIMIT 64";
static POINT: SqlQuery<Selector, Label> = SqlQuery::new("point", QUERY, BUDGET).require_index();
static DYNAMIC: SqlEndpoint =
    SqlEndpoint::new("scan_or_point", &[Readings::NAME, Pairs::NAME], BUDGET);

#[query]
pub fn execute(ctx: &mut QueryCtx<'_, '_>, statement: String, params: Value) -> Result<Vec<Value>> {
    DYNAMIC.run(ctx, &statement, &params)
}

#[query]
pub fn explain(ctx: &mut QueryCtx<'_, '_>, statement: String, params: Value) -> Result<Value> {
    DYNAMIC.explain(ctx, &statement, &params)
}

#[mutation]
pub fn edit(ctx: &mut MutationCtx<'_, '_>, key: f64, row: Option<Reading>) -> Result<Vec<Label>> {
    match row {
        Some(row) => Readings::set(ctx, &key, &row)?,
        None => Readings::delete(ctx, &key)?,
    }
    POINT.run(ctx, &Selector { key })
}

#[mutation]
pub fn put_key(
    ctx: &mut MutationCtx<'_, '_>,
    table: String,
    key: Value,
    label: String,
) -> Result<()> {
    ctx.set(
        CollectionRef::local(&table),
        &key,
        Reading {
            label,
            visible: true,
        }
        .encode()?,
    )
}

#[mutation]
pub fn put_integer(ctx: &mut MutationCtx<'_, '_>, key: i64, label: String) -> Result<()> {
    Integers::set(
        ctx,
        &key,
        &Reading {
            label,
            visible: true,
        },
    )
}

#[query]
pub fn get_key(ctx: &mut QueryCtx<'_, '_>, table: String, key: Value) -> Result<Option<Value>> {
    ctx.get(CollectionRef::local(&table), &key)
}

static APP: App = App::new(&[
    &Readings,
    &Pairs,
    &Integers,
    &Signed,
    &Unsigned,
    &POINT,
    &DYNAMIC,
    &EXECUTE,
    &EXPLAIN,
    &EDIT,
    &PUT_KEY,
    &PUT_INTEGER,
    &GET_KEY,
    &app::RAW,
]);

fn fixture(name: &str) -> Fixture {
    Fixture::with_app(name, NativeRuntime::new(&APP).manifest().unwrap(), &APP)
}

fn edit_row(f: &mut Fixture, key: f64, row: Option<(&str, bool)>) -> Value {
    f.mutate(
        "edit",
        EditArgs {
            key,
            row: row.map(|(label, visible)| Reading {
                label: label.into(),
                visible,
            }),
        }
        .encode()
        .unwrap(),
    )
    .unwrap()
}

fn store_text(f: &mut Fixture, table: &str, text: &str, label: &str) -> Result<Value> {
    // Keep the source token until admission knows the mutation's argument schema,
    // just as an HTTP call does. The guest then uses the typed SDK key operand.
    let label = serde_json::to_string(label).unwrap();
    let (method, raw) = if table == "integers" {
        (
            "put_integer",
            format!(r#"{{"key":{text},"label":{label}}}"#),
        )
    } else {
        let table = serde_json::to_string(table).unwrap();
        (
            "put_key",
            format!(r#"{{"table":{table},"key":{text},"label":{label}}}"#),
        )
    };
    let request = flower_protocol::json::parse_json(raw.as_bytes()).unwrap();
    let ambiguous = flower_protocol::json::needs_integer_source(&request);
    let args = flower_protocol::json::from_json(&request).unwrap();
    let mut call = Fixture::who();
    if ambiguous {
        call.numeric_inputs.insert(b"db".to_vec(), raw.into());
    }
    f.engine.invoke_mutation(
        b"db",
        "sql",
        method,
        &args,
        &MutationOptions {
            call,
            ..Default::default()
        },
    )
}

fn fetch(f: &Fixture, table: &str, key: Value) -> Value {
    f.query(
        "get_key",
        GetKeyArgs {
            table: table.into(),
            key,
        }
        .encode()
        .unwrap(),
    )
    .unwrap()
}

fn check_plans(f: &Fixture, statement: &str, params: Value, expected: &[&str], addresses: usize) {
    // OR FALSE prevents the planner from using the key. Both executions see the same
    // read transaction, caller, projection, order, and SQL limits.
    let scan = statement.replace(" ORDER BY", " OR 1 = 0 ORDER BY");
    let reader = f.engine.reader();
    let view = reader.view().unwrap();
    let opts = Fixture::who();
    let execute = |method: &str, sql: &str| {
        let args = dynamic_args(sql, params.clone());
        let target = view.authorize(b"db", "sql", method, &args, &opts).unwrap();
        view.query_certified(b"db", &target, &args, &opts).unwrap()
    };
    for (sql, path) in [
        (statement, "primary_key_lookup"),
        (scan.as_str(), "bounded_collection_scan"),
    ] {
        assert_eq!(
            execute("explain", sql).0.as_object().unwrap()["access"],
            Value::from(path)
        );
    }
    let (point, observed) = execute("execute", statement);
    let (scanned, _) = execute("execute", &scan);
    assert_eq!(ids(&point), ids(&scanned), "{statement}");
    assert_eq!(ids(&point), expected, "{statement}");
    assert_eq!(observed.dependencies(), addresses, "{statement}");
}

#[test]
fn numeric_point_matches_scan_for_neighbors_and_decimal_literal() {
    let mut f = fixture("numeric-keys");
    let cases = [
        (
            f64::from_bits(2.0_f64.to_bits() - 2),
            "1.9999999999999996170",
            "witness",
        ),
        (2.0_f64.next_down(), "1.9999999999999998", "below"),
        (2.0, "2", "two"),
        (2.0_f64.next_up(), "2.0000000000000004", "above"),
        (f64::from_bits(1), "5e-324", "subnormal"),
        (f64::MAX, "1.7976931348623157e308", "max"),
    ];
    for (key, _, label) in cases {
        assert_eq!(ids(&edit_row(&mut f, key, Some((label, true)))), [label]);
    }
    for (key, literal, label) in cases {
        check_plans(&f, &QUERY.replace(":key", literal), empty(), &[label], 1);
        let params = Selector { key }.encode().unwrap();
        check_plans(&f, QUERY, params.clone(), &[label], 1);
        assert_eq!(ids(&f.sql("point", params).unwrap()), [label]);
    }
}

#[test]
fn required_numeric_index_keeps_the_same_dependencies_as_the_table_grows() {
    // Use fresh views without cached answers. The largest collection also
    // exceeds the named query's 64-row budget for a collection scan.
    for size in [3, 64, 4096] {
        let f = fixture("numeric-probes");
        let write = f.engine.store().begin_write().unwrap();
        let collection = write
            .intern(
                b"db",
                flower_engine::host::qualify_collection("sql", "readings").as_bytes(),
            )
            .unwrap();
        for i in 0..size {
            let (key, label) = match i {
                0 => (-0.0, "negative"),
                1 => (0.0, "positive"),
                2 => (2.0_f64.next_down(), "neighbor"),
                _ => (f64::from(i), "other"),
            };
            let address = Value::Number(key).canonical_json().unwrap();
            let row = format!(r#"{{"label":"{label}","visible":true}}"#);
            write
                .put_record(b"db", collection, address.as_bytes(), row.as_bytes())
                .unwrap();
        }
        write.commit().unwrap();
        let reader = f.engine.reader();
        let view = reader.view().unwrap();
        let opts = Fixture::who();
        for (key, expected, addresses) in [
            (2.0_f64.next_down(), &["neighbor"][..], 1),
            (2.0, &[][..], 1),
            (0.0, &["negative", "positive"][..], 2),
        ] {
            let args = app::RawArgs {
                plan: "point".into(),
                params: Selector { key }.encode().unwrap(),
            }
            .encode()
            .unwrap();
            let target = view.authorize(b"db", "sql", "raw", &args, &opts).unwrap();
            let (rows, observed) = view.query_certified(b"db", &target, &args, &opts).unwrap();
            assert_eq!(ids(&rows), expected, "{size} rows");
            assert_eq!(observed.dependencies(), addresses, "{size} rows");
        }
    }
}

#[test]
fn signed_zero_and_tuple_points_match_scan_in_promised_order() {
    let mut f = fixture("numeric-tuples");
    for (table, text, label) in [
        ("readings", "0", "z"),
        ("readings", "-0", "a"),
        ("pairs", "[1.9999999999999996170,-0]", "y"),
        ("pairs", "[1.9999999999999996170,0]", "b"),
        ("pairs", "[2,0]", "different"),
    ] {
        store_text(&mut f, table, text, label).unwrap();
    }
    for zero in [-0.0, 0.0] {
        check_plans(
            &f,
            QUERY,
            Selector { key: zero }.encode().unwrap(),
            &["a", "z"],
            2,
        );
        let key = (f64::from_bits(2.0_f64.to_bits() - 2), zero)
            .encode()
            .unwrap();
        check_plans(
            &f,
            &QUERY.replace("readings", "pairs"),
            Value::Object([("key".into(), key)].into()),
            &["b", "y"],
            2,
        );
    }
}

#[test]
fn staged_and_reopened_numeric_points_respect_visibility_and_deletion() {
    let mut f = fixture("numeric-reopen");
    let key = 2.0_f64.next_down();
    let params = Selector { key }.encode().unwrap();
    assert_eq!(
        ids(&edit_row(&mut f, key, Some(("visible", true)))),
        ["visible"]
    );
    assert!(ids(&edit_row(&mut f, key, Some(("hidden", false)))).is_empty());
    check_plans(&f, QUERY, params.clone(), &[], 1);
    assert_eq!(fetch(&f, "readings", Value::Number(key)), Value::Null);
    assert_eq!(
        ids(&edit_row(&mut f, key, Some(("again", true)))),
        ["again"]
    );

    // Relinquish this fixture's cleanup path so the reopened fixture owns it.
    let path = std::mem::take(&mut f.path);
    drop(f);
    let mut engine = Engine::new(GroupStore::open(&path).unwrap());
    engine
        .reload_module(b"db", "sql", Box::new(NativeRuntime::new(&APP)))
        .unwrap();
    let mut f = Fixture { engine, path };
    assert_eq!(
        fetch(&f, "readings", Value::Number(key))
            .as_object()
            .unwrap()["label"],
        Value::from("again")
    );
    check_plans(&f, QUERY, params.clone(), &["again"], 1);
    assert!(ids(&edit_row(&mut f, key, None)).is_empty());
    assert_eq!(fetch(&f, "readings", Value::Number(key)), Value::Null);
    check_plans(&f, QUERY, params, &[], 1);
}

#[test]
fn integer_key_text_is_validated_before_rounding_and_decimal_strings_cover_full_ranges() {
    let mut f = fixture("numeric-integer");
    store_text(&mut f, "integers", "2.00e0", "exact").unwrap();
    for invalid in [
        "1.99999999999999999999",
        "1.9999999999999996170",
        "9007199254740992",
        "-9007199254740992",
    ] {
        assert_eq!(
            store_text(&mut f, "integers", invalid, "invalid")
                .unwrap_err()
                .code,
            flower_sdk::error::codes::INVALID_ARGUMENT,
            "{invalid}"
        );
    }
    assert_eq!(
        fetch(&f, "integers", Value::Number(2.0))
            .as_object()
            .unwrap()["label"],
        Value::from("exact")
    );
    for (table, text, key) in [
        (
            "integers",
            "9007199254740991",
            Value::Number(9_007_199_254_740_991.0),
        ),
        (
            "integers",
            "-9007199254740991",
            Value::Number(-9_007_199_254_740_991.0),
        ),
        (
            "signed",
            r#""-9223372036854775808""#,
            DecimalI64(i64::MIN).encode().unwrap(),
        ),
        (
            "signed",
            r#""9223372036854775807""#,
            DecimalI64(i64::MAX).encode().unwrap(),
        ),
        (
            "unsigned",
            r#""18446744073709551615""#,
            DecimalU64(u64::MAX).encode().unwrap(),
        ),
    ] {
        store_text(&mut f, table, text, "exact").unwrap();
        assert_eq!(
            fetch(&f, table, key).as_object().unwrap()["label"],
            Value::from("exact"),
            "{text}"
        );
    }
    for (table, outside) in [
        ("signed", r#""-9223372036854775809""#),
        ("signed", r#""9223372036854775808""#),
        ("unsigned", r#""18446744073709551616""#),
    ] {
        assert_eq!(
            store_text(&mut f, table, outside, "outside")
                .unwrap_err()
                .code,
            flower_sdk::error::codes::SCHEMA_MISMATCH,
            "{outside}"
        );
    }
}

#[test]
fn a_numeric_point_and_scan_skip_older_key_shapes_after_redeployment() {
    let manifest = NativeRuntime::new(&APP).manifest().unwrap();
    let mut old = manifest.clone();
    let Value::Object(root) = &mut old else {
        panic!()
    };
    // The named query requires a numeric primary key. The dynamic endpoint
    // and the ordinary collection mutations work on both schema versions.
    root.remove("sql");
    let Some(Value::Array(collections)) = root.get_mut("collections") else {
        panic!()
    };
    for collection in collections {
        let Value::Object(fields) = collection else {
            panic!()
        };
        let schema = match fields["name"].as_str() {
            Some("readings") => String::SCHEMA,
            Some("pairs") => <(f64, String)>::SCHEMA,
            _ => continue,
        };
        fields.insert("key".into(), schema.to_value().unwrap());
    }
    let mut f = Fixture::with_app("numeric-redeploy", old, &APP);
    store_text(&mut f, "readings", r#""2""#, "old scalar").unwrap();
    store_text(&mut f, "pairs", r#"[1,"2"]"#, "old pair").unwrap();
    f.engine
        .deploy(
            b"db",
            "sql",
            [92; 32],
            b"",
            &manifest,
            Box::new(NativeRuntime::new(&APP)),
        )
        .unwrap();
    for (table, raw, value) in [
        ("readings", "2", Value::Number(2.0)),
        ("pairs", "[1,2]", (1.0, 2.0).encode().unwrap()),
    ] {
        store_text(&mut f, table, raw, "current").unwrap();
        let params = Value::Object([("key".into(), value)].into());
        for predicate in [
            "_key = :key",
            "_key = :key AND _key >= :key",
            "_key >= :key AND _key = :key",
        ] {
            let sql = QUERY
                .replace("readings", table)
                .replace("_key = :key", predicate);
            check_plans(&f, &sql, params.clone(), &["current"], 1);
        }
        let sql = QUERY
            .replace("readings", table)
            .replace("_key = :key", "NOT (_key >= :key)");
        let rows = f.query("execute", dynamic_args(&sql, params)).unwrap();
        assert!(ids(&rows).is_empty(), "{sql}");
    }
}
