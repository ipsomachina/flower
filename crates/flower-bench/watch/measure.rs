//! Release sender microbenchmark. Inputs are already evaluated and authorized.
#![allow(dead_code)]
#[cfg(feature = "count-allocations")]
mod allocations;
#[cfg(not(feature = "candidate"))]
mod baseline;
#[cfg(feature = "candidate")]
mod candidate;
#[cfg(feature = "candidate")]
use candidate::diff_rendered;

use flower_sdk::Value;
use std::hint::black_box;

fn rows() -> Vec<Value> {
    (0..4096)
        .map(|id| {
            Value::Object(
                [
                    ("id".into(), Value::Number(id as f64)),
                    (
                        "title".into(),
                        Value::String(format!("Shipment {id:04} for the morning route")),
                    ),
                    ("done".into(), Value::Bool(false)),
                ]
                .into(),
            )
        })
        .collect()
}

#[cfg(not(feature = "candidate"))]
fn diff_rendered(before: &[u8], after: &[u8]) -> Option<String> {
    if before == after {
        return None;
    }
    let old = serde_json::from_slice(before).ok()?;
    let new = serde_json::from_slice(after).ok()?;
    let patch = serde_json::to_string(&baseline::diff(&old, &new)?).ok()?;
    (patch.len() < after.len()).then_some(patch)
}

#[cfg(not(feature = "count-allocations"))]
fn cpu_ns() -> u64 {
    let mut time = std::mem::MaybeUninit::uninit();
    // SAFETY: clock_gettime initializes the provided timespec on success.
    assert_eq!(
        unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, time.as_mut_ptr()) },
        0
    );
    // SAFETY: The return code above established initialization.
    let time = unsafe { time.assume_init() };
    time.tv_sec as u64 * 1_000_000_000 + time.tv_nsec as u64
}

fn measure<T>(case: &str, stage: &str, mut operation: impl FnMut() -> T) {
    #[cfg(feature = "count-allocations")]
    {
        drop(black_box(operation())); // Exclude one-time initialization from steady-state counts.
        let (calls, bytes, peak, retained) = allocations::measure(&mut operation);
        println!("{case},{stage},{calls},{bytes},{peak},{retained}");
    }
    #[cfg(not(feature = "count-allocations"))]
    {
        for _ in 0..5 {
            black_box(operation());
        }
        let mut batches = [0; 9];
        for batch in &mut batches {
            let start = cpu_ns();
            for _ in 0..30 {
                black_box(operation());
            }
            *batch = (cpu_ns() - start) / 30;
        }
        batches.sort();
        println!("{case},{stage},cpu_ns,{}", batches[batches.len() / 2]);
    }
}

fn main() {
    #[cfg(not(feature = "count-allocations"))]
    println!("case,stage,unit,value");
    #[cfg(feature = "count-allocations")]
    println!("case,stage,allocation_calls,bytes_requested,peak_extra_live,retained_output");
    let candidate = cfg!(feature = "candidate");
    let build = if candidate { "candidate" } else { "baseline" };
    let original = rows();
    let before = Value::Array(original.clone()).canonical_json().unwrap();
    for case in ["sparse", "dense", "reorder", "unchanged"] {
        let mut edited = original.clone();
        let mark = |row: &mut Value| {
            let Value::Object(row) = row else {
                unreachable!()
            };
            row.insert("done".into(), Value::Bool(true));
        };
        match case {
            "sparse" => mark(&mut edited[2048]),
            "dense" => edited.iter_mut().for_each(mark),
            "reorder" => edited.reverse(),
            _ => {}
        }
        let value = Value::Array(edited);
        let after = value.canonical_json().unwrap();
        if candidate {
            measure(case, "render", || {
                black_box(&value).canonical_json().unwrap()
            });
        }
        measure(case, &format!("{build}_diff"), || {
            diff_rendered(black_box(before.as_bytes()), black_box(after.as_bytes()))
        });

        // A Merge Patch for a changed top-level array is the entire array.
        // This is a hypothetical envelope used solely to measure that alternative.
        if case != "unchanged" {
            let frame = || {
                format!(
                    "event: merge\ndata: {{\"revision\":2,\"id\":12,\"base\":10,\"merge\":{}}}\n\n",
                    black_box(&after)
                )
            };
            if candidate {
                measure(case, "merge_frame", frame);
            }
            #[cfg(not(feature = "count-allocations"))]
            {
                let snapshot = format!(
                    "event: snapshot\ndata: {{\"revision\":2,\"id\":12,\"history\":null,\"value\":{after}}}\n\n"
                );
                let bytes = |patch: Option<String>| {
                    let Some(ops) = patch else {
                        return snapshot.len();
                    };
                    format!("event: patch\ndata: {{\"revision\":2,\"id\":12,\"base\":10,\"patch\":{ops}}}\n\n").len()
                };
                if candidate {
                    println!("{case},snapshot_frame,bytes,{}", snapshot.len());
                    println!("{case},merge_frame,bytes,{}", frame().len());
                }
                let patch_bytes = bytes(diff_rendered(before.as_bytes(), after.as_bytes()));
                // The current sender compares both complete frames for this subscriber.
                let selected = if candidate {
                    patch_bytes.min(snapshot.len())
                } else {
                    patch_bytes
                };
                println!("{case},{build}_frame,bytes,{selected}");
            }
        }
    }
}
