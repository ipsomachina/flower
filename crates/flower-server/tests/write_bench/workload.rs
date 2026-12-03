//! Compare SQL and Rust writes on the same target rows. Collect allocation and
//! read diagnostics outside the timed samples.
use crate::{allocations, support};
use flower_engine::{
    engine::{CallOptions, Engine, MultiStep, MutationOptions, PrepareOutcome},
    patch::decode_patch,
};
use flower_sdk::{App, FlowerType, Value};
use serde_json::{Value as Json, json};
use std::time::Instant;

pub struct Operation {
    pub app: &'static App,
    pub methods: [&'static str; 2],
    pub args: fn(&str) -> Value,
    pub survivors: fn(usize) -> usize,
}

fn diagnostic(
    engine: &mut Engine,
    method: &str,
    args: &Value,
    size: usize,
) -> (Json, Option<Vec<u8>>) {
    let opts = MutationOptions::default();
    let (result, count, peak) = allocations::count(|| {
        engine
            .prepare_mutation(b"db", "app", method, args, &opts)
            .unwrap()
    });
    let PrepareOutcome::Patch(prepared) = result else {
        panic!("expected prepared patch")
    };
    let patch = decode_patch(&prepared.patch).unwrap();
    // Measure the method's distinct row lookups and index ranges on a fresh snapshot.
    let step = MultiStep {
        db: b"db".to_vec(),
        module: "app".into(),
        method: method.into(),
        args: args.clone(),
    };
    let (_, reads) = engine
        .prepare_transaction_multi_locked(&[step], &opts)
        .unwrap();
    #[derive(serde::Deserialize)]
    struct RangeRead(String, Vec<u8>, Option<Vec<u8>>);
    #[derive(serde::Deserialize)]
    struct Footprint {
        rows: Vec<(String, Vec<u8>)>,
        ranges: Vec<RangeRead>,
        overflowed: bool,
    }
    let footprint: Footprint =
        serde_json::from_value(serde_json::to_value(reads).unwrap()).unwrap();
    let mut keys: std::collections::BTreeSet<_> = footprint
        .rows
        .into_iter()
        .filter_map(|(table, key)| (table == "Records").then_some(key))
        .collect();
    let (mut index, mut scans) = (0, 0);
    for RangeRead(table, start, end) in footprint.ranges {
        if table == "IndexEntries" {
            index += 1;
        }
        if table == "Records" {
            // get_record_bounded represents a point read by [key,key + NUL).
            if end.as_deref().and_then(|bound| bound.strip_suffix(&[0])) == Some(start.as_slice()) {
                keys.insert(start);
            } else {
                scans += 1;
            }
        }
    }
    let records = keys.len();
    assert_eq!(scans, 0, "unexpected collection scan");
    assert!(!footprint.overflowed);
    if size <= 128 {
        assert_eq!(prepared.outcome.unwrap(), Value::Number(size as f64));
        assert_eq!(patch.records.len(), size);
        assert_eq!(index, 1, "one full equality bucket");
        assert_eq!(records, size, "distinct row lookups");
    } else {
        assert!(prepared.outcome.is_err());
        assert!(patch.records.is_empty() && patch.indexes.is_empty());
    }
    let metric = json!({
        "allocations_prepare": count,
        "heap_peak_prepare_bytes": peak,
        "patch_bytes": prepared.patch.len(),
        "record_effects": patch.records.len(),
        "index_effects": patch.indexes.len(),
        "distinct_record_probes": records,
        "index_ranges": index,
        "collection_scans": scans,
    });
    (metric, (!patch.failed).then_some(prepared.patch))
}

pub fn isolated(op: &Operation) {
    let opts = MutationOptions::default();
    let rounds = support::rounds().min(50);
    for (n, foreign) in [
        (0, 100),
        (1, 100),
        (10, 100),
        (100, 100),
        (128, 100),
        (129, 100),
        (10, 0),
        (10, 4096),
    ] {
        let (_dir, mut engine) = support::engine(op.app);
        support::run_seed(&mut engine, "x", foreign);
        support::run_seed(&mut engine, "p", n);
        let args = (op.args)("p");
        let (rust, rust_patch) = diagnostic(&mut engine, op.methods[0], &args, n as usize);
        let (sql, sql_patch) = diagnostic(&mut engine, op.methods[1], &args, n as usize);
        assert_eq!(
            rust_patch, sql_patch,
            "same result and byte-identical committed effects"
        );
        // Time preparation on an unchanged index bucket before measuring commits.
        let mut prep = [Vec::new(), Vec::new()];
        for sample in 0..rounds + 5 {
            for index in [sample % 2, 1 - sample % 2] {
                let start = Instant::now();
                let result = engine
                    .prepare_mutation(b"db", "app", op.methods[index], &args, &opts)
                    .unwrap();
                let elapsed = start.elapsed();
                std::hint::black_box(result);
                if sample >= 5 {
                    prep[index].push(elapsed);
                }
            }
        }
        let [rust_prep, sql_prep] = prep;
        support::samples(
            &format!("{}_prepare", op.methods[0]),
            n as usize,
            foreign as usize,
            rust_prep,
            rust.clone(),
        );
        support::samples(
            &format!("{}_prepare", op.methods[1]),
            n as usize,
            foreign as usize,
            sql_prep,
            sql.clone(),
        );
        let mut times = [Vec::new(), Vec::new()];
        for sample in 0..rounds + 5 {
            // Alternating which method goes first balances the storage caches.
            for index in [sample % 2, 1 - sample % 2] {
                support::run_seed(&mut engine, "p", n);
                let start = Instant::now();
                let result = engine.invoke_mutation(b"db", "app", op.methods[index], &args, &opts);
                let elapsed = start.elapsed();
                if n <= 128 {
                    assert_eq!(result.unwrap(), Value::Number(f64::from(n)));
                } else {
                    assert!(result.is_err());
                }
                if sample >= 5 {
                    times[index].push(elapsed);
                }
            }
        }
        let [rust_times, sql_times] = times;
        support::samples(
            op.methods[0],
            n as usize,
            foreign as usize,
            rust_times,
            rust,
        );
        support::samples(op.methods[1], n as usize, foreign as usize, sql_times, sql);
    }
}

pub async fn mixed(op: &Operation) {
    let (_dir, node, hub, _stop) = support::live(op.app).await;
    let opts = MutationOptions::default();
    let call = CallOptions::default();
    let rounds = support::rounds().min(40);
    let groups: Vec<_> = (0..8).map(|i| format!("g{i}")).collect();
    let mut receivers = Vec::new();
    for group in &groups {
        node.mutate(
            b"db",
            "app",
            "seed",
            &support::seed_args(group, 0, 10),
            &opts,
        )
        .await
        .unwrap();
        let args = support::app::Project {
            project: group.clone(),
        }
        .encode()
        .unwrap();
        let (_, rx) = hub
            .subscribe_with(b"db", "app", "sql_index", &args, &call, false)
            .await
            .unwrap();
        receivers.push(rx);
    }
    for (load, hot) in [("dispersed", false), ("hot", true)] {
        let mut times = [Vec::new(), Vec::new()];
        for sample in 0..rounds + 8 {
            let group = if hot { 0 } else { sample % 8 };
            let project = &groups[group];
            for index in [sample % 2, 1 - sample % 2] {
                let params = (op.args)(project);
                let key = support::app::Id {
                    id: format!("{project}-0000"),
                }
                .encode()
                .unwrap();
                let project_params = support::app::Project {
                    project: project.clone(),
                }
                .encode()
                .unwrap();
                let evaluations = hub.evaluations();
                let start = Instant::now();
                let (write, point, indexed) = tokio::join!(
                    node.mutate(b"db", "app", op.methods[index], &params, &opts),
                    node.query(b"db", "app", "rust_key", &key, &call),
                    node.query(b"db", "app", "sql_index", &project_params, &call),
                );
                assert_eq!(
                    write.unwrap().outcome,
                    flower_cluster::types::ResponseOutcome::Value(b"10".to_vec())
                );
                point.unwrap();
                indexed.unwrap();
                support::owner_event(&mut receivers[group], "b", (op.survivors)(10)).await;
                let elapsed = start.elapsed();
                assert_eq!(hub.evaluations() - evaluations, 1);
                if sample >= 8 {
                    times[index].push(elapsed);
                }
                node.mutate(
                    b"db",
                    "app",
                    "seed",
                    &support::seed_args(project, 0, 10),
                    &opts,
                )
                .await
                .unwrap();
                support::owner_event(&mut receivers[group], "a", 10).await;
            }
        }
        for (method, times) in op.methods.iter().zip(times) {
            support::samples(
                &format!("{method}_{load}"),
                10,
                70,
                times,
                json!({"watchers":8,"reevaluations":1,"parallel_reads":2,"modified":10}),
            );
        }
    }
}
