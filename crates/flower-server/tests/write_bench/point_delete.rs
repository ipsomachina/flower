//! An ordinary Rust deletion, with the same primary key and before-image
//! restored before each measurement. This fixture also compiles on BASE.
use crate::{allocations, support};
use flower_engine::{
    engine::{MutationOptions, PrepareOutcome},
    patch::decode_patch,
};
use flower_sdk::prelude::*;
use std::time::Instant;

#[mutation]
pub fn remove_task(ctx: &mut MutationCtx<'_, '_>, id: String) -> Result<()> {
    support::app::Tasks::delete(ctx, &id)
}

static APP: App = App::new(&[&support::app::BASE, &REMOVE_TASK]);

#[test]
#[ignore = "release measurement"]
fn ordinary_delete_key() {
    let (_dir, mut engine) = support::engine(&APP);
    support::run_seed(&mut engine, "x", 100);
    let args = RemoveTaskArgs {
        id: "p-0000".into(),
    }
    .encode()
    .unwrap();
    let opts = MutationOptions::default();
    let mut times = Vec::new();
    for i in 0..support::rounds() + 10 {
        support::run_seed(&mut engine, "p", 1);
        let start = Instant::now();
        let result = engine
            .invoke_mutation(b"db", "app", "remove_task", &args, &opts)
            .unwrap();
        let elapsed = start.elapsed();
        assert_eq!(result, flower_sdk::Value::Null);
        if i >= 10 {
            times.push(elapsed);
        }
    }
    support::run_seed(&mut engine, "p", 1);
    let (result, count, peak) = allocations::count(|| {
        engine
            .prepare_mutation(b"db", "app", "remove_task", &args, &opts)
            .unwrap()
    });
    let PrepareOutcome::Patch(prepared) = result else {
        panic!("expected prepared patch")
    };
    assert_eq!(prepared.outcome.unwrap(), flower_sdk::Value::Null);
    let patch = decode_patch(&prepared.patch).unwrap();
    assert_eq!(patch.record_counts(), (0, 1));
    assert_eq!(patch.indexes.len(), 1);
    support::samples(
        "rust_delete_key",
        1,
        100,
        times,
        serde_json::json!({
            "allocations_prepare": count,
            "heap_peak_prepare_bytes": peak,
            "patch_bytes": prepared.patch.len(),
            "record_effects": patch.records.len(),
            "index_effects": patch.indexes.len()
        }),
    );
}
