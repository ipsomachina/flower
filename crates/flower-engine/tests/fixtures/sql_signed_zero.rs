//! SQL equality across canonical numeric keys, including both signs of zero.
use super::{Fixture, NativeRuntime, Value, ids};
use flower_sdk::{CollectionRef, ReadCtx, SqlBudget, SqlEndpoint, prelude::*};

#[derive(FlowerType)]
pub struct Sample {
    label: String,
    x: f64,
    y: f64,
}

#[collection(name = "numbers", key = f64, value = Sample, index(name = "by_xy", fields(x, y)))]
pub struct Numbers;
#[collection(name = "pairs", key = (f64, f64), value = Sample)]
pub struct Pairs;
type Four = (f64, f64, f64, f64);
#[collection(name = "wide", key = (Four, Four, Four, Four), value = Sample)]
pub struct Wide;

static SQL: SqlEndpoint = SqlEndpoint::new(
    "indexed",
    &[Numbers::NAME, Pairs::NAME, Wide::NAME],
    SqlBudget::new(4, 20_000, 40_000),
)
.require_index();

#[mutation]
pub fn put(ctx: &mut MutationCtx<'_, '_>, table: String, key: Value, row: Sample) -> Result<()> {
    ctx.set(CollectionRef::local(&table), &key, row.encode()?)
}

#[derived]
pub fn matches(ctx: &mut DerivedCtx<'_, '_>, statement: String, key: Value) -> Result<Vec<Value>> {
    SQL.run(
        ctx,
        &statement,
        &Value::Object([(String::from("key"), key)].into()),
    )
}

#[query]
pub fn read(ctx: &mut QueryCtx<'_, '_>, statement: String, key: Value) -> Result<Value> {
    ctx.get_derived("", "matches", &MatchesArgs { statement, key }.encode()?)
}

static SCAN: SqlEndpoint = SqlEndpoint::new(
    "reference",
    &[Numbers::NAME, Pairs::NAME],
    SqlBudget::scan(16, 20_000, 40_000),
);

#[query]
pub fn compare(ctx: &mut QueryCtx<'_, '_>, statement: String, key: Value) -> Result<Vec<Value>> {
    let params = if statement.contains(":key") {
        Value::Object([(String::from("key"), key)].into())
    } else {
        Value::Object(Default::default())
    };
    let indexed = SQL.run(ctx, &statement, &params)?;
    // OR FALSE prevents the planner from extracting an equality for either index.
    let scan = statement.replace(" ORDER BY", " OR 1 = 0 ORDER BY");
    let reference = SCAN.run(ctx, &scan, &params)?;
    Ok(vec![Value::Array(indexed), Value::Array(reference)])
}

static APP: App = App::new(&[
    &Numbers, &Pairs, &Wide, &SQL, &SCAN, &PUT, &MATCHES, &READ, &COMPARE,
]);

#[test]
fn stored_number_does_not_change_when_decoded_by_a_scan() {
    let f = Fixture::with_app(
        "numeric-address",
        NativeRuntime::new(&APP).manifest().unwrap(),
        &APP,
    );
    // Construct the physical addresses directly, before any typed guest conversion.
    let write = f.engine.store().begin_write().unwrap();
    let collection = write
        .intern(
            b"db",
            flower_engine::host::qualify_collection("sql", "numbers").as_bytes(),
        )
        .unwrap();
    for (input, label) in [("1.9999999999999996170", "fraction"), ("2", "integer")] {
        let address = flower_engine::json::canonicalize_key(input.as_bytes())
            .unwrap()
            .unwrap();
        let row = format!(r#"{{"label":"{label}","x":0,"y":0}}"#);
        write
            .put_record(b"db", collection, &address, row.as_bytes())
            .unwrap();
    }
    write.commit().unwrap();
    let args = CompareArgs {
        statement: "SELECT label AS id FROM numbers WHERE _key = 2 ORDER BY label LIMIT 4".into(),
        key: Value::Null,
    }
    .encode()
    .unwrap();
    let result = f.query("compare", args).unwrap();
    let plans = result.as_array().unwrap();
    assert_eq!(ids(&plans[0]), ids(&plans[1]));
    assert_eq!(ids(&plans[0]), ["integer"]);
}

#[test]
fn numeric_keys_agree_with_scans_after_canonical_json_round_trips() {
    let mut f = Fixture::with_app(
        "numeric-roundtrip",
        NativeRuntime::new(&APP).manifest().unwrap(),
        &APP,
    );
    let request: serde_json::Value = serde_json::from_str("1.9999999999999996170").unwrap();
    let input = flower_protocol::json::from_json(&request).unwrap();
    let witness = f64::decode(input).unwrap();
    assert_eq!(witness, 2.0_f64.next_down().next_down());
    assert!(i64::decode(Value::Number(witness)).is_err());
    let adjacent = 2.0_f64.next_down();
    let rows = [
        (witness, "fraction"),
        (adjacent, "neighbor"),
        (2.0, "integer"),
        (9_007_199_254_740_991.0, "limit"),
    ];
    for (x, label) in rows {
        seed(&mut f, "numbers", Value::Number(x), label, x, -0.0);
        seed(
            &mut f,
            "pairs",
            (x, -0.0_f64).encode().unwrap(),
            label,
            x,
            0.0,
        );
    }
    // Reload from disk, including the secondary index maintained during the writes.
    let path = std::mem::take(&mut f.path);
    drop(f);
    let mut engine = super::Engine::new(super::GroupStore::open(&path).unwrap());
    engine
        .reload_module(b"db", "sql", Box::new(NativeRuntime::new(&APP)))
        .unwrap();
    let f = Fixture { engine, path };
    let check = |table: &str, predicate: &str, key: Value, label: &str| {
        let statement =
            format!("SELECT label AS id FROM {table} WHERE {predicate} ORDER BY label LIMIT 4");
        let args = CompareArgs { statement, key }.encode().unwrap();
        let result = f.query("compare", args).unwrap();
        let results = result.as_array().unwrap();
        assert_eq!(ids(&results[0]), ids(&results[1]), "{predicate}");
        assert_eq!(ids(&results[0]), [label], "{predicate}");
    };
    check("numbers", "_key = 2", Value::Number(2.0), "integer");
    check(
        "numbers",
        "_key = 1.9999999999999996170",
        Value::Number(witness),
        "fraction",
    );
    for (x, label) in rows {
        check("numbers", "_key = :key", Value::Number(x), label);
        check("numbers", "x = :key AND y = 0", Value::Number(x), label);
        check(
            "pairs",
            "_key = :key",
            (x, 0.0_f64).encode().unwrap(),
            label,
        );
    }
}

fn find(f: &Fixture, table: &str, predicate: &str, key: Value) -> Result<Value> {
    let statement =
        format!("SELECT label AS id FROM {table} WHERE {predicate} ORDER BY label LIMIT 4");
    f.query("read", ReadArgs { statement, key }.encode()?)
}

fn seed(f: &mut Fixture, table: &str, key: Value, label: &str, x: f64, y: f64) {
    let row = Sample {
        label: label.into(),
        x,
        y,
    };
    f.mutate(
        "put",
        PutArgs {
            table: table.into(),
            key,
            row,
        }
        .encode()
        .unwrap(),
    )
    .unwrap();
}

#[test]
fn signed_zero_points_and_buckets_observe_absent_aliases_and_share_the_candidate_budget() {
    let mut f = Fixture::with_app(
        "signed-zero",
        NativeRuntime::new(&APP).manifest().unwrap(),
        &APP,
    );
    let point = |f: &Fixture, n| find(f, "numbers", "_key = :key", Value::Number(n)).unwrap();
    let bucket = |f: &Fixture, n| find(f, "numbers", "x = :key AND y = :key", Value::Number(n));
    assert!(ids(&point(&f, 0.0)).is_empty());
    assert!(ids(&bucket(&f, 0.0).unwrap()).is_empty());
    seed(&mut f, "numbers", Value::Number(-0.0), "a", -0.0, -0.0);
    assert_eq!(ids(&point(&f, 0.0)), ["a"]);
    assert_eq!(ids(&bucket(&f, 0.0).unwrap()), ["a"]);
    seed(&mut f, "numbers", Value::Number(0.0), "b", 0.0, 0.0);
    seed(&mut f, "numbers", Value::Number(1.0), "c", -0.0, 0.0);
    seed(&mut f, "numbers", Value::Number(2.0), "d", 0.0, -0.0);
    for sign in [-0.0, 0.0] {
        assert_eq!(ids(&point(&f, sign)), ["a", "b"]);
        assert_eq!(ids(&bucket(&f, sign).unwrap()), ["a", "b", "c", "d"]);
    }
    seed(&mut f, "numbers", Value::Number(3.0), "e", 0.0, -0.0);
    assert_eq!(bucket(&f, 0.0).unwrap_err().code, flower_sql::SQL_BUDGET);
}

#[test]
fn tuple_zero_aliases_are_complete_and_exponential_expansion_is_bounded() {
    let mut f = Fixture::with_app(
        "tuple-zero",
        NativeRuntime::new(&APP).manifest().unwrap(),
        &APP,
    );
    let key = (0.0_f64, -0.0_f64).encode().unwrap();
    let point = |f: &Fixture| find(f, "pairs", "_key = :key", key.clone()).unwrap();
    assert!(ids(&point(&f)).is_empty());
    for (x, y, label) in [
        (-0.0_f64, -0.0_f64, "a"),
        (-0.0, 0.0, "b"),
        (0.0, -0.0, "c"),
        (0.0, 0.0, "d"),
    ] {
        seed(&mut f, "pairs", (x, y).encode().unwrap(), label, x, y);
    }
    assert_eq!(ids(&point(&f)), ["a", "b", "c", "d"]);
    let four = (0.0_f64, 0.0_f64, 0.0_f64, 0.0_f64);
    let wide_key = (four, four, four, four).encode().unwrap();
    assert_eq!(
        find(&f, "wide", "_key = :key", wide_key).unwrap_err().code,
        flower_sql::SQL_BUDGET
    );
}

mod redeployment {
    use super::*;
    use crate::app::{EXPLAIN_PLAN, ExplainPlanArgs, RAW};
    use flower_sdk::SqlQuery;

    #[derive(FlowerType)]
    pub struct Legacy {
        col: Value,
    }
    #[derive(FlowerType)]
    pub struct Narrowed {
        col: (),
    }
    #[collection(name = "documents", key = String, value = Legacy, index(name = "by_col", fields(col)))]
    pub struct LegacyDocuments;
    #[collection(name = "documents", key = String, value = Narrowed, index(name = "by_col", fields(col)))]
    pub struct NarrowedDocuments;

    #[mutation]
    pub fn store_legacy(ctx: &mut MutationCtx<'_, '_>, id: String, col: Value) -> Result<()> {
        LegacyDocuments::set(ctx, &id, &Legacy { col })
    }

    #[derive(FlowerType)]
    struct Selector {
        needle: Value,
    }
    #[derive(FlowerType)]
    struct Row {
        id: String,
    }

    const STATEMENT: &str = "SELECT _key AS id FROM documents WHERE col = :needle LIMIT 4";
    const BUDGET: SqlBudget = SqlBudget::new(4, 20_000, 40_000);
    static SCAN: SqlQuery<Selector, Row> = SqlQuery::new("lookup", STATEMENT, BUDGET);
    static INDEXED: SqlQuery<Selector, Row> =
        SqlQuery::new("lookup", STATEMENT, BUDGET).require_index();
    static OLD: App = App::new(&[&LegacyDocuments, &STORE_LEGACY, &SCAN, &RAW]);
    static NEW: App = App::new(&[&NarrowedDocuments, &INDEXED, &RAW, &EXPLAIN_PLAN]);

    #[test]
    fn redeployed_null_column_index_matches_signed_zeros_inside_legacy_json_objects() {
        let manifest = NativeRuntime::new(&OLD).manifest().unwrap();
        let mut f = Fixture::with_app("legacy-json-zero", manifest, &OLD);
        let object = |n| Value::Object([("n".into(), Value::Number(n))].into());
        let values = |n| {
            [
                ("object", object(n)),
                ("array", Value::Array(vec![object(n)])),
            ]
        };
        for (id, col) in values(-0.) {
            f.mutate(
                "store_legacy",
                StoreLegacyArgs { id: id.into(), col }.encode().unwrap(),
            )
            .unwrap();
        }

        let lookup = |f: &Fixture| {
            for (id, needle) in values(0.) {
                assert_eq!(
                    ids(&f
                        .sql("lookup", Selector { needle }.encode().unwrap())
                        .unwrap()),
                    [id]
                );
            }
        };
        lookup(&f);
        f.engine
            .deploy(
                b"db",
                "sql",
                [92; 32],
                b"",
                &NativeRuntime::new(&NEW).manifest().unwrap(),
                Box::new(NativeRuntime::new(&NEW)),
            )
            .unwrap();
        let explain = f
            .query(
                "explain_plan",
                ExplainPlanArgs {
                    plan: "lookup".into(),
                }
                .encode()
                .unwrap(),
            )
            .unwrap();
        let info = explain.as_object().unwrap();
        assert_eq!(info["access"], Value::from("index_equality"));
        assert_eq!(info["index"], Value::from("by_col"));
        lookup(&f);
    }
}
