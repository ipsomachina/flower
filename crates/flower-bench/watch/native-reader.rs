//! Measure one public DeltaStream delivery from a preloaded, in-memory SSE chunk.
#[cfg(feature = "count-allocations")]
mod allocations;

use flower_client::testing::{MockReply, MockTransport};
use flower_client::watch::{WatchEvent, WatchOptions};
use serde_json::Value;
use std::fmt::Write;
use std::hint::black_box;

const ROWS: usize = 1024;
const BATCHES: usize = 9;
const PER_BATCH: usize = 16;
const READINGS: [&str; 4] = ["1.9999999999999998", "-0.0", "1.0000000000000002", "0.1"];

fn snapshot(id: usize) -> String {
    let mut frame = format!(
        "event: snapshot\ndata: {{\"revision\":{id},\"id\":{id},\"history\":{{\"group\":\"tasks\",\"incarnation\":\"1\"}},\"value\":["
    );
    for row in 0..ROWS {
        if row != 0 {
            frame.push(',');
        }
        let reading = READINGS[(id + row) % READINGS.len()];
        write!(
            frame,
            "{{\"id\":{row},\"reading\":{reading},\"title\":\"Shipment {row:04} for the morning route\"}}"
        )
        .unwrap();
    }
    frame.push_str("]}\n\n");
    frame
}

fn patch(id: usize) -> String {
    let base = id - 1;
    let reading = READINGS[id % READINGS.len()];
    format!(
        "event: patch\ndata: {{\"revision\":{id},\"id\":{id},\"base\":{base},\"patch\":[{{\"op\":\"replace\",\"path\":\"/512/reading\",\"value\":{reading}}}]}}\n\n"
    )
}

#[cfg(not(feature = "count-allocations"))]
fn cpu_ns() -> u64 {
    let mut time = std::mem::MaybeUninit::uninit();
    // SAFETY: The successful call initializes the timespec.
    assert_eq!(
        unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, time.as_mut_ptr()) },
        0
    );
    let time = unsafe { time.assume_init() };
    time.tv_sec as u64 * 1_000_000_000 + time.tv_nsec as u64
}

fn measure(case: &str, frame: fn(usize) -> String) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let (reply, source) = MockReply::event_stream(&snapshot(1));
    let client = MockTransport::scripted([reply]).client();
    let mut stream = rt
        .block_on(client.watch_deltas(
            "db",
            "tasks",
            "list",
            &Value::Null,
            &WatchOptions::default(),
        ))
        .unwrap();
    drop(rt.block_on(stream.next_event()).unwrap().unwrap());
    let mut samples = Vec::new();
    let mut mismatches = 0;
    let mut first_mismatch = None;
    for batch in 0..=BATCHES {
        let mut totals = [0; 3];
        for i in 0..PER_BATCH {
            let id = 2 + batch * PER_BATCH + i;
            let expected = READINGS[id % READINGS.len()]
                .parse::<f64>()
                .unwrap()
                .to_bits();
            source.push(&frame(id));
            let mut receive = || {
                let event = rt.block_on(stream.next_event()).unwrap().unwrap();
                let WatchEvent::Snapshot { revision, value } = &event else {
                    panic!("unexpected reset")
                };
                assert_eq!(*revision, id as u64);
                assert_eq!(value.as_array().unwrap().len(), ROWS);
                assert_eq!(value[512]["id"].as_u64(), Some(512));
                let bits = value[512]["reading"].as_f64().unwrap().to_bits();
                if batch != 0 && bits != expected {
                    mismatches += 1;
                    first_mismatch.get_or_insert((READINGS[id % READINGS.len()], expected, bits));
                }
                black_box(event)
            };
            #[cfg(feature = "count-allocations")]
            {
                let (calls, bytes, _, _) = allocations::measure(&mut receive);
                totals[1] += calls as u64;
                totals[2] += bytes as u64;
            }
            #[cfg(not(feature = "count-allocations"))]
            {
                let start = cpu_ns();
                drop(receive());
                totals[0] += cpu_ns() - start;
            }
        }
        if batch != 0 {
            samples.push(totals.map(|total| total / PER_BATCH as u64));
        }
    }
    if let Some((literal, expected, actual)) = first_mismatch {
        eprintln!("{case}: {literal} expected {expected:#018x}, received {actual:#018x}");
    }
    let median = |field: usize| {
        let mut values: Vec<_> = samples.iter().map(|sample| sample[field]).collect();
        values.sort_unstable();
        values[BATCHES / 2]
    };
    #[cfg(feature = "count-allocations")]
    println!(
        "{case},allocations,{},bytes,{},mismatches,{mismatches}",
        median(1),
        median(2)
    );
    #[cfg(not(feature = "count-allocations"))]
    println!("{case},cpu_ns,{},mismatches,{mismatches}", median(0));
}

fn main() {
    measure("sparse_patch", patch);
    measure("full_snapshot", snapshot);
}
