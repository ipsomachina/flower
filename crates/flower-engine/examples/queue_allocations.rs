//! Count the Rust heap requested by one real queue claim plan on 16 × 64 KiB
//! payloads. Run with an existing scratch directory. The private databases
//! are removed on exit. Setup, validation, hashing and disk commits fall
//! outside the allocation window.
use flower_engine::{engine::Engine, storage::GroupStore, work_queue::NewItem};
use flower_sdk::Value;
use sha2::{Digest, Sha256};
use std::alloc::{GlobalAlloc, Layout, System};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

struct CountingAllocator;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
static CALLS: AtomicUsize = AtomicUsize::new(0);
static REQUESTED: AtomicUsize = AtomicUsize::new(0);

fn allocated(size: usize) {
    CALLS.fetch_add(1, Relaxed);
    REQUESTED.fetch_add(size, Relaxed);
    PEAK.fetch_max(LIVE.fetch_add(size, Relaxed) + size, Relaxed);
}

// SAFETY: All allocation and deallocation use System with the original
// arguments. Accounting uses atomics and does not allocate or access pointers.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: The caller provided a valid non-zero layout.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            allocated(layout.size());
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: The caller provided a valid non-zero layout.
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            allocated(layout.size());
        }
        ptr
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        // SAFETY: The caller owns this System allocation and its matching layout.
        let result = unsafe { System.realloc(ptr, layout, size) };
        if !result.is_null() {
            LIVE.fetch_sub(layout.size(), Relaxed);
            allocated(size);
        }
        result
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        // SAFETY: The caller owns this System allocation and its matching layout.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

fn measure(database: &Path, mode: &str) {
    const ITEMS: usize = 16;
    const PAYLOAD_BYTES: usize = 64 * 1024;
    let engine = Engine::new(GroupStore::create(database).unwrap());
    let mut ids = Vec::new();
    for index in 0..ITEMS {
        let name = format!("order-{index:03}");
        let payload = Value::String(format!("{index:05}{}", "x".repeat(PAYLOAD_BYTES - 5)));
        let delay = if mode == "promoted" { 100 } else { 0 };
        let mut item = NewItem::new("jobs", &payload, delay, 3);
        item.name = Some(&name);
        ids.push(engine.enqueue_item(b"d", &item, 10 + index as u64).unwrap());
    }
    if mode == "redelivered" {
        assert_eq!(
            engine
                .poll_queue(b"d", "jobs", 116, ITEMS, 1)
                .unwrap()
                .len(),
            ITEMS
        );
        ids.sort(); // All leases lapse at once: their IDs break the tie.
    }
    let tokens: Vec<_> = (0..ITEMS).map(|index| format!("{index:032x}")).collect();

    let initial = LIVE.load(Relaxed);
    PEAK.store(initial, Relaxed);
    let count = CALLS.load(Relaxed);
    let cumulative = REQUESTED.load(Relaxed);
    let plan = engine
        .plan_poll_queue(b"d", "jobs", ITEMS, 2000, 516, &tokens)
        .unwrap();
    let peak = PEAK.load(Relaxed) - initial;
    let calls = CALLS.load(Relaxed) - count;
    let bytes = REQUESTED.load(Relaxed) - cumulative;
    let retained = LIVE.load(Relaxed) - initial;

    assert_eq!(plan.outcome.len(), ITEMS);
    let mut digest = Sha256::new();
    for (index, claim) in plan.outcome.iter().enumerate() {
        assert_eq!(claim.id, ids[index]);
        assert_eq!(claim.token, tokens[index]);
        assert_eq!(claim.attempts, if mode == "redelivered" { 2 } else { 1 });
        let value = claim.to_value().canonical_json().unwrap();
        digest.update((value.len() as u64).to_le_bytes());
        digest.update(value.as_bytes());
    }
    for write in &plan.writes {
        digest.update(write.collection.to_le_bytes());
        digest.update((write.key.len() as u64).to_le_bytes());
        digest.update(&write.key);
        digest.update([u8::from(write.value.is_some())]);
        if let Some(value) = &write.value {
            digest.update((value.len() as u64).to_le_bytes());
            digest.update(value);
        }
    }
    println!(
        "{mode},{calls},{bytes},{peak},{retained},{}",
        flower_engine::hex::encode(&digest.finalize())
    );
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let [scratch] = args.as_slice() else {
        return Err("Usage: queue_allocations SCRATCH_DIRECTORY".into());
    };
    let dir = tempfile::Builder::new()
        .prefix("flower-queue-")
        .tempdir_in(scratch)?;
    println!("mode,allocation_calls,requested_bytes,peak_extra_bytes,returned_extra_bytes,sha256");
    for mode in ["ready", "promoted", "redelivered"] {
        measure(&dir.path().join(mode), mode);
    }
    Ok(())
}
