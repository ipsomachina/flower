//! Measure the existing indexed 32-row SQL write with real, timed file syncs.
use super::{meter, workload};
use flower_engine::{
    GroupStore,
    engine::{Engine, MutationOptions, PrepareOutcome},
    runtime::NativeRuntime,
};
use flower_sdk::{Value, prelude::*};
use redb::{Database, StorageBackend, backends::FileBackend};
use serde_json::json;
use std::{
    fs::File,
    io,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Instant,
};

#[derive(Debug, Default)]
struct Counters {
    reads: AtomicU64,
    writes: AtomicU64,
    bytes: AtomicU64,
    syncs: AtomicU64,
    sync_ns: AtomicU64,
    write_ns: AtomicU64,
}
impl Counters {
    fn snapshot(&self) -> [u64; 6] {
        [
            &self.reads,
            &self.writes,
            &self.bytes,
            &self.syncs,
            &self.sync_ns,
            &self.write_ns,
        ]
        .map(|counter| counter.load(Relaxed))
    }
}
#[derive(Debug)]
struct TimedBackend<B>(B, Arc<Counters>);
impl<B: StorageBackend> StorageBackend for TimedBackend<B> {
    fn len(&self) -> io::Result<u64> {
        self.0.len()
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        self.0.set_len(len)
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        self.1.reads.fetch_add(1, Relaxed);
        self.0.read(offset, out)
    }
    fn write(&self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let start = Instant::now();
        let result = self.0.write(offset, bytes);
        self.1
            .write_ns
            .fetch_add(start.elapsed().as_nanos() as u64, Relaxed);
        self.1.writes.fetch_add(1, Relaxed);
        self.1.bytes.fetch_add(bytes.len() as u64, Relaxed);
        result
    }
    fn sync_data(&self) -> io::Result<()> {
        let start = Instant::now();
        let result = self.0.sync_data();
        self.1
            .sync_ns
            .fetch_add(start.elapsed().as_nanos() as u64, Relaxed);
        self.1.syncs.fetch_add(1, Relaxed);
        result
    }
    fn close(&self) -> io::Result<()> {
        self.0.close()
    }
}

#[derive(Default)]
struct Samples {
    wall: Vec<u64>,
    prepare: Vec<u64>,
    apply: Vec<u64>,
    sync: Vec<u64>,
    cpu_us: u64,
    io: [u64; 6],
    patch_bytes: usize,
}

fn emit(name: &str, samples: Samples) {
    fn percentiles(mut ns: Vec<u64>) -> serde_json::Value {
        ns.sort_unstable();
        let q = |p: usize| ns[(ns.len() * p).div_ceil(100) - 1];
        json!({"p50_ns":q(50_usize),"p95_ns":q(95),"p99_ns":q(99)})
    }
    let [reads, writes, bytes, syncs, sync_ns, write_ns] = samples.io;
    assert_eq!(samples.wall.len() as u64, syncs);
    println!(
        "ENTITY_BENCH {}",
        json!({"name":name,"operations":samples.wall.len(),
        "wall_ns":samples.wall.iter().sum::<u64>(),"latency":percentiles(samples.wall),
        "prepare":percentiles(samples.prepare),"apply":percentiles(samples.apply),
        "sync_latency":percentiles(samples.sync),"cpu_us":samples.cpu_us,
        "file_reads":reads,"file_writes":writes,"file_write_bytes":bytes,"syncs":syncs,
        "sync_ns":sync_ns,"file_write_ns":write_ns,"patch_bytes":samples.patch_bytes})
    );
}

#[test]
#[ignore = "seven-pair release SQL control, timed syncs and adjacent single-row writes"]
fn warm_sql_control() {
    run(None, false);
}

#[test]
#[ignore = "the same SQL and point-write control with full-width commit revisions"]
fn late_revision_sql_control() {
    run(Some(u64::MAX - 1024), false);
}

#[test]
#[ignore = "long CPU control in real redb without filesystem waits"]
fn memory_sql_control() {
    run(None, true);
}

fn run(initial_revision: Option<u64>, memory: bool) {
    let dir = tempfile::tempdir().unwrap();
    let counts = Arc::new(Counters::default());
    let mut builder = Database::builder();
    builder.set_cache_size(32 << 20);
    let db = if memory {
        let backend = TimedBackend(redb::backends::InMemoryBackend::new(), counts.clone());
        builder.create_with_backend(backend).unwrap()
    } else {
        let file = File::options()
            .create_new(true)
            .read(true)
            .write(true)
            .open(dir.path().join("store"))
            .unwrap();
        let backend = TimedBackend(FileBackend::new(file).unwrap(), counts.clone());
        builder.create_with_backend(backend).unwrap()
    };
    let mut engine = Engine::new(GroupStore::from_database(db, None).unwrap());
    let guest = NativeRuntime::new(&workload::APP);
    engine
        .deploy(
            b"parcels",
            "edit",
            [9; 32],
            b"",
            &guest.manifest().unwrap(),
            Box::new(guest),
        )
        .unwrap();
    engine.reader().set_query_cache_bytes(0);
    if let Some(revision) = initial_revision {
        let tx = engine.store().begin_write().unwrap();
        tx.set_meta_u64(b"parcels", flower_engine::storage::meta::REVISION, revision)
            .unwrap();
        tx.commit().unwrap();
    }
    let mut position = 0;
    let mut submit = |name, args, samples: Option<&mut Samples>| {
        let io = counts.snapshot();
        let cpu = meter::cpu_us();
        let start = Instant::now();
        let PrepareOutcome::Patch(patch) = engine
            .prepare_mutation(b"parcels", "edit", name, &args, &MutationOptions::default())
            .unwrap()
        else {
            panic!("expected a new patch")
        };
        let prepared = start.elapsed().as_nanos() as u64;
        position += 1;
        let result = engine
            .apply_patch(&patch.patch, position)
            .unwrap()
            .result
            .unwrap();
        let wall = start.elapsed().as_nanos() as u64;
        if let Some(s) = samples {
            s.cpu_us += meter::cpu_us().zip(cpu).map_or(0, |(b, a)| b - a);
            let end = counts.snapshot();
            let delta: [u64; 6] = std::array::from_fn(|i| end[i] - io[i]);
            s.wall.push(wall);
            s.prepare.push(prepared);
            s.apply.push(wall - prepared);
            s.sync.push(delta[4]);
            for (counter, change) in s.io.iter_mut().zip(delta) {
                *counter += change;
            }
            s.patch_bytes += patch.patch.len();
        }
        result
    };
    for first in (0..2048).step_by(32) {
        submit(
            "seed",
            workload::SeedArgs {
                first,
                count: 32,
                note: "x".repeat(64),
            }
            .encode()
            .unwrap(),
            None,
        );
    }
    let (mut sql, mut adjacent) = (Samples::default(), Samples::default());
    // Both phases touch every bucket. Alternate which operation runs first
    // within each pair to sample the same host conditions.
    let (warm, samples): (u32, u32) = if memory { (512, 2048) } else { (128, 128) };
    for i in 0..warm + samples {
        let note = if (i / 64) % 2 == 0 { "a" } else { "b" }.repeat(64);
        let batch = workload::SetArgs {
            note: note.clone(),
            bucket: (i % 64).to_string(),
        }
        .encode()
        .unwrap();
        let plain = workload::SaveArgs {
            id: i * 61 % 2048,
            note,
        }
        .encode()
        .unwrap();
        let measure = i >= warm;
        let mut operations = [
            ("bulk", batch, Value::Number(32.0), &mut sql),
            ("save", plain, Value::Null, &mut adjacent),
        ];
        if i % 2 == 1 {
            operations.reverse();
        }
        for (name, args, expected, samples) in operations {
            assert_eq!(submit(name, args, measure.then_some(samples)), expected);
        }
    }
    emit("sql32", sql);
    emit("adjacent_write", adjacent);
}
