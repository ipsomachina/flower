//! Baseline workloads. Keep the driver and fixture byte-identical across versions.
//! Run in release: cargo test -p flower-server --release --test bounded_writes_history_bench -- --ignored --nocapture --test-threads 1
extern crate alloc;
#[path = "write_bench/allocations.rs"]
mod allocations;
#[path = "write_bench/support.rs"]
mod support;

use std::hint::black_box;
use std::time::Instant;

use flower_engine::engine::{CallOptions, MutationOptions, PrepareOutcome};
use flower_sdk::FlowerType;
use serde_json::json;

use support::{app, engine, live, owner_event, put_args, rounds, run_seed, samples, seed_args};

#[test]
#[ignore = "release measurement"]
fn historical() {
    let (_dir, mut engine) = engine(&app::APP);
    run_seed(&mut engine, "p", 10);
    run_seed(&mut engine, "x", 100);
    let rounds = rounds();
    let opt = CallOptions::default();
    let reader = engine.reader();
    for (name, args) in [
        (
            "rust_key",
            app::Id {
                id: "p-0000".into(),
            }
            .encode()
            .unwrap(),
        ),
        (
            "sql_key",
            app::Id {
                id: "p-0000".into(),
            }
            .encode()
            .unwrap(),
        ),
        (
            "sql_index",
            app::Project {
                project: "p".into(),
            }
            .encode()
            .unwrap(),
        ),
    ] {
        let mut times = Vec::new();
        for i in 0..rounds + 10 {
            let start = Instant::now();
            for _ in 0..32 {
                black_box(
                    reader
                        .invoke_query(b"db", "app", name, &args, &opt)
                        .unwrap(),
                );
            }
            if i >= 10 {
                times.push(start.elapsed() / 32);
            }
        }
        let view = reader.view().unwrap();
        let auth = view.authorize(b"db", "app", name, &args, &opt).unwrap();
        let (_, cert) = view.query_certified(b"db", &auth, &args, &opt).unwrap();
        let cert = serde_json::to_value(cert.as_ref()).unwrap();
        let (_, allocs, peak) = allocations::count(|| {
            reader
                .invoke_query(b"db", "app", name, &args, &opt)
                .unwrap()
        });
        let counts = json!({"allocations":allocs,"heap_peak_bytes":peak,"point_deps":cert["records"].as_array().unwrap().len(),"index_ranges":cert["ranges"].as_array().unwrap().len(),"collection_scans":cert["scans"].as_array().unwrap().len(),"certificate_bytes":cert["bytes"]});
        samples(
            name,
            if name == "sql_index" { 10 } else { 1 },
            100,
            times,
            counts,
        );
    }
    let mut times = Vec::new();
    let opts = MutationOptions::default();
    for i in 0..rounds + 10 {
        engine
            .invoke_mutation(b"db", "app", "put", &put_args("p", "a"), &opts)
            .unwrap();
        let args = put_args("p", "b");
        let start = Instant::now();
        engine
            .invoke_mutation(b"db", "app", "put", &args, &opts)
            .unwrap();
        if i >= 10 {
            times.push(start.elapsed());
        }
    }
    let args = put_args("p", "a");
    let (outcome, allocs, peak) = allocations::count(|| {
        engine
            .prepare_mutation(b"db", "app", "put", &args, &opts)
            .unwrap()
    });
    let PrepareOutcome::Patch(patch) = outcome else {
        panic!("missing patch")
    };
    samples(
        "rust_put",
        1,
        100,
        times,
        json!({"allocations_prepare":allocs,"heap_peak_prepare_bytes":peak,"patch_bytes":patch.patch.len()}),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "release measurement on an in-process Raft member and watch hub"]
async fn historical_watch() {
    let (_dir, node, hub, _stop) = live(&app::APP).await;
    let opts = MutationOptions::default();
    for (project, count) in [("p", 1), ("x", 100)] {
        node.mutate(b"db", "app", "seed", &seed_args(project, 0, count), &opts)
            .await
            .unwrap();
    }
    let args = app::Project {
        project: "p".into(),
    }
    .encode()
    .unwrap();
    let (_, mut rx) = hub
        .subscribe_with(
            b"db",
            "app",
            "sql_index",
            &args,
            &CallOptions::default(),
            false,
        )
        .await
        .unwrap();
    let (mut foreign, mut relevant) = (Vec::new(), Vec::new());
    let rounds = rounds();
    let before = hub.evaluations();
    for i in 0..rounds + 10 {
        let owner = if i % 2 == 0 { "b" } else { "a" };
        let args = put_args("x", owner);
        let start = Instant::now();
        node.mutate(b"db", "app", "put", &args, &opts)
            .await
            .unwrap();
        if i >= 10 {
            foreign.push(start.elapsed());
        }
        let args = put_args("p", owner);
        let start = Instant::now();
        node.mutate(b"db", "app", "put", &args, &opts)
            .await
            .unwrap();
        owner_event(&mut rx, owner, 1).await;
        if i >= 10 {
            relevant.push(start.elapsed());
        }
    }
    assert_eq!(hub.evaluations() - before, (rounds + 10) as u64);
    samples(
        "watch_foreign_commit",
        1,
        100,
        foreign,
        json!({"reevaluations":0}),
    );
    samples(
        "watch_relevant_delivery",
        1,
        100,
        relevant,
        json!({"reevaluations":1}),
    );
}
