//! Shared, deterministic workload. This file also builds at the pre-feature SHA.
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use flower_engine::{
    GroupStore,
    engine::{CallOptions, Engine, MutationOptions, PrepareOutcome, RetryIdentity},
    retention::request_fingerprint,
    retry::ScopedIdentity,
    runtime::NativeRuntime,
};
use flower_sdk::{Component, Failure, SqlBudget, SqlWrite, Value, prelude::*};
use serde_json::json;

use super::{allocations, meter};

const DB: &[u8] = b"parcels";
const APP_NAME: &str = "edit";

#[derive(FlowerType)]
pub struct Parcel {
    pub note: String,
    pub bucket: String,
    pub serial: u32,
}

#[collection(name = "parcels", key = u32, value = Parcel,
    index(name = "by_bucket", fields(bucket), types(String)))]
pub struct Parcels;
#[collection(name = "clock", key = u32, value = u32)]
pub struct Clock;

#[query]
pub fn read(ctx: &mut QueryCtx<'_, '_>, id: u32) -> Result<Option<Parcel>> {
    Parcels::get(ctx, &id)
}

#[mutation]
pub fn seed(ctx: &mut MutationCtx<'_, '_>, first: u32, count: u32, note: String) -> Result<()> {
    let mut serial = Clock::get(ctx, &0)?.unwrap_or(0);
    for id in first..first + count {
        serial = serial
            .checked_add(1)
            .ok_or_else(|| fail("overflow", "Serial exhausted"))?;
        Parcels::set(
            ctx,
            &id,
            &Parcel {
                note: note.clone(),
                bucket: (id / 32).to_string(),
                serial,
            },
        )?;
    }
    Clock::set(ctx, &0, &serial)
}

#[mutation]
pub fn save(ctx: &mut MutationCtx<'_, '_>, id: u32, note: String) -> Result<()> {
    let mut row = Parcels::get(ctx, &id)?.ok_or_else(|| fail("missing", "Parcel missing"))?;
    row.note = note;
    Parcels::set(ctx, &id, &row)
}

// The fixture owns all manual-mode writers. A persistent collection-wide
// sequence gives recreated rows a fresh serial; deleting a row cannot reset it.
#[mutation]
pub fn manual(ctx: &mut MutationCtx<'_, '_>, id: u32, note: String, expected: u32) -> Result<()> {
    let mut row =
        Parcels::get(ctx, &id)?.ok_or_else(|| fail("manual_conflict", "Parcel changed"))?;
    if row.serial != expected {
        return Err(fail("manual_conflict", "Parcel changed"));
    }
    let next = Clock::get(ctx, &0)?
        .unwrap()
        .checked_add(1)
        .ok_or_else(|| fail("overflow", "Serial exhausted"))?;
    Clock::set(ctx, &0, &next)?;
    row.serial = next;
    row.note = note;
    Parcels::set(ctx, &id, &row)
}

#[derive(FlowerType)]
pub struct SetArgs {
    pub note: String,
    pub bucket: String,
}
pub static UPDATE: SqlWrite<SetArgs> = SqlWrite::new(
    "relabel",
    "UPDATE parcels SET note = :note WHERE bucket = :bucket",
    SqlBudget::new(33, 2_000_000, 2_000_000),
    32,
);
#[mutation]
pub fn bulk(ctx: &mut MutationCtx<'_, '_>, note: String, bucket: String) -> Result<u32> {
    UPDATE.run(ctx, &SetArgs { note, bucket })
}

#[mutation]
pub fn echo(ctx: &mut MutationCtx<'_, '_>, id: u32) -> Result<u32> {
    let _ = ctx;
    Ok(id)
}

pub static COMMON: [&dyn Component; 9] = [
    &Parcels, &Clock, &READ, &SEED, &SAVE, &MANUAL, &UPDATE, &BULK, &ECHO,
];
pub static APP: App = App::new(&[&COMMON]);
// The manual comparator exports no unversioned writer. Both insertion and
// replacement obtain their serial from the same transactional counter.
pub static MANUAL_APP: App = App::new(&[&Parcels, &Clock, &SEED, &READ, &MANUAL]);

const ROUNDS: usize = 96;
type Command = (Value, MutationOptions);
pub struct Mode {
    pub name: &'static str,
    pub read: &'static str,
    pub save: &'static str,
    pub prepare: fn(u32, String, Value, u64) -> Command,
    pub fingerprint: fn(&str, &Value, &MutationOptions) -> [u8; 32],
}

impl Mode {
    fn check_conflict(&self, failure: &Failure) {
        let expected = match self.name {
            "global" => "stale_revision",
            "entity" => "stale_entity",
            "manual" => "manual_conflict",
            _ => panic!("{} refused a valid save: {failure:?}", self.name),
        };
        assert_eq!(failure.code, expected, "{failure:?}");
    }
}

fn fingerprint(name: &str, args: &Value, opts: &MutationOptions) -> [u8; 32] {
    request_fingerprint(APP_NAME, name, args, opts.expected_revision).unwrap()
}

fn direct(id: u32, note: String, _: Value, _: u64) -> Command {
    (
        SaveArgs { id, note }.encode().unwrap(),
        MutationOptions::default(),
    )
}
pub const ORDINARY: Mode = Mode {
    name: "ordinary",
    read: "read",
    save: "save",
    fingerprint,
    prepare: direct,
};
pub const GLOBAL: Mode = Mode {
    name: "global",
    read: "read",
    save: "save",
    fingerprint,
    prepare: |id, note, row, revision| {
        let (args, mut opts) = direct(id, note, row, revision);
        opts.expected_revision = Some(revision);
        (args, opts)
    },
};
pub const MANUAL_MODE: Mode = Mode {
    name: "manual",
    read: "read",
    save: "manual",
    fingerprint,
    prepare: |id, note, row, _| {
        let expected = Parcel::decode(row).unwrap().serial;
        (
            ManualArgs { id, note, expected }.encode().unwrap(),
            MutationOptions::default(),
        )
    },
};

pub(super) struct Fixture {
    _tmp: tempfile::TempDir,
    path: PathBuf,
    pub(super) engine: Engine,
    pub(super) counts: Arc<meter::Io>,
    position: u64,
}
impl Fixture {
    pub(super) fn new(app: &'static App, rows: u32, size: usize) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("store");
        let (db, counts) = meter::database(&path);
        let mut engine = Engine::new(GroupStore::from_database(db, None).unwrap());
        let guest = NativeRuntime::new(app);
        engine
            .deploy(
                DB,
                APP_NAME,
                [9; 32],
                b"",
                &guest.manifest().unwrap(),
                Box::new(guest),
            )
            .unwrap();
        engine.reader().set_query_cache_bytes(0);
        let mut f = Self {
            _tmp: tmp,
            path,
            engine,
            counts,
            position: 0,
        };
        for first in (0..rows).step_by(32) {
            let args = SeedArgs {
                first,
                count: 32.min(rows - first),
                note: "x".repeat(size),
            }
            .encode()
            .unwrap();
            f.submit("seed", &args, &MutationOptions::default())
                .0
                .unwrap();
        }
        f
    }
    pub(super) fn submit(
        &mut self,
        method: &str,
        args: &Value,
        options: &MutationOptions,
    ) -> (Result<Value>, usize, bool) {
        let prepared = self
            .engine
            .prepare_mutation(DB, APP_NAME, method, args, options)
            .unwrap();
        match prepared {
            PrepareOutcome::Done(outcome) => (outcome, 0, false),
            PrepareOutcome::Replayed(outcome, _) => (outcome, 0, true),
            PrepareOutcome::Patch(patch) => {
                self.position += 1;
                let applied = self
                    .engine
                    .apply_patch(&patch.patch, self.position)
                    .unwrap();
                (applied.result, patch.patch.len(), applied.duplicate)
            }
        }
    }
    fn compact_size(self) -> u64 {
        drop(self.engine);
        let mut db = redb::Database::open(&self.path).unwrap();
        db.compact().unwrap();
        drop(db);
        self.path.metadata().unwrap().len()
    }
    fn read_diagnostic(&self, method: &str) -> serde_json::Value {
        let reader = self.engine.reader();
        let view = reader.view().unwrap();
        let args = ReadArgs { id: 0 }.encode().unwrap();
        let opt = CallOptions::default();
        let authorized = view.authorize(DB, APP_NAME, method, &args, &opt).unwrap();
        let ((_, cert), calls, peak) =
            allocations::count(|| view.query_certified(DB, &authorized, &args, &opt).unwrap());
        let cert = serde_json::to_value(cert.as_ref()).unwrap();
        let scans = cert["scans"].as_array().unwrap().len();
        let points = cert["records"].as_array().unwrap().len();
        assert_eq!(scans, 0);
        let before = reader.query_cache_stats();
        let io_before = self.counts.snapshot();
        let drafts: Vec<_> = (0..128)
            .map(|id| open(&reader, method, id % 32, false))
            .collect();
        let after = reader.query_cache_stats();
        let new_writes = self.counts.snapshot()[2] - io_before[2];
        assert_eq!(
            (after.entries, after.bytes, new_writes),
            (before.entries, before.bytes, 0)
        );
        drop(drafts);
        json!({"point_dependencies":points,"scans":scans,"read_allocations":calls,"read_heap_peak_bytes":peak,
            "cache_entry_delta_128_forms":after.entries-before.entries,"file_write_bytes_128_forms":new_writes})
    }
}

pub(super) fn open(
    reader: &flower_engine::engine::EngineReader,
    method: &str,
    id: u32,
    global: bool,
) -> (Value, u64) {
    let view = reader.view().unwrap();
    let options = CallOptions::default();
    let args = ReadArgs { id }.encode().unwrap();
    let authorized = view
        .authorize(DB, APP_NAME, method, &args, &options)
        .unwrap();
    (
        view.query_as(DB, &authorized, &args, &options).unwrap(),
        if global {
            view.revision(DB).unwrap()
        } else {
            0
        },
    )
}

fn distribution(mut times: Vec<Duration>) -> serde_json::Value {
    if times.is_empty() {
        return serde_json::Value::Null;
    }
    times.sort_unstable();
    let at = |p: usize| times[(p * times.len()).div_ceil(100) - 1].as_nanos();
    json!({"p50_ns":at(50),"p95_ns":at(95),"p99_ns":at(99)})
}

pub fn workload(app: &'static App, mode: &Mode, rows: u32, size: usize, clients: usize, hot: bool) {
    let mut f = Fixture::new(app, rows, size);
    let diagnostics = f.read_diagnostic(mode.read);
    let mut diag = None;
    let mut meter = None;
    let mut patch_bytes = 0;
    let (mut accepted, mut rejected) = (Vec::new(), Vec::new());
    let (mut ok, mut false_conflicts, mut true_conflicts) = (0, 0, 0);
    for wave in 0..(8 + ROUNDS.div_ceil(clients)) {
        if wave == 8 {
            meter = Some(meter::Meter::start(&f.counts, ROUNDS));
        }
        let mut drafts = Vec::with_capacity(clients);
        for client in 0..clients {
            let id = ((wave * 61 + if hot { 0 } else { client }) % rows as usize) as u32;
            let start = Instant::now();
            let (row, revision) = open(&f.engine.reader(), mode.read, id, mode.name == "global");
            let note = if wave % 2 == 0 { "a" } else { "b" }.repeat(size);
            let command = (mode.prepare)(id, note, row, revision);
            drafts.push((command, start.elapsed()));
        }
        for (client, ((args, opts), read_cost)) in drafts.into_iter().enumerate() {
            if diag.is_none() {
                let (_, allocations, peak) = allocations::count(|| {
                    f.engine
                        .prepare_mutation(DB, APP_NAME, mode.save, &args, &opts)
                        .unwrap()
                });
                // A separate speculative prepare records distinct storage
                // dependencies. This instrumentation stays outside timing.
                use flower_engine::speculation::PrepareMutation;
                let mut probe = f.engine.speculation(Arc::default(), None).speculator();
                probe
                    .prepare_mutation(DB, APP_NAME, mode.save, &args, &opts)
                    .unwrap();
                let cert = probe.certificate();
                let reads = serde_json::to_value(cert.reads()).unwrap();
                let dependencies = reads["rows"].as_array().unwrap();
                let ranges = reads["ranges"].as_array().unwrap();
                let scans = ranges.iter().filter(|r| r[0] == "Records").count();
                assert_eq!(scans, 0);
                assert_eq!(reads["overflowed"], false);
                diag = Some(
                    json!({"prepare_allocations":allocations,"prepare_heap_peak_bytes":peak,
                    "distinct_storage_point_reads":dependencies.len(),
                    "distinct_record_point_reads":dependencies.iter().filter(|r| r[0]=="Records").count(),
                    "record_ranges":scans}),
                );
            }
            let start = Instant::now();
            let (outcome, len, _) = f.submit(mode.save, &args, &opts);
            let elapsed = start.elapsed() + read_cost;
            if let Some(meter) = &mut meter {
                meter.observe(elapsed);
                patch_bytes += len;
                match outcome {
                    Ok(_) => {
                        ok += 1;
                        accepted.push(elapsed);
                    }
                    Err(failure) => {
                        rejected.push(elapsed);
                        mode.check_conflict(&failure);
                        if hot && client > 0 {
                            true_conflicts += 1;
                        } else {
                            false_conflicts += 1;
                        }
                    }
                }
            }
        }
    }
    let times = meter.unwrap().finish(&f.counts);
    let count = times["operations"].as_u64().unwrap() as usize;
    let expected = if mode.name == "ordinary" || (!hot && mode.name != "global") {
        count
    } else {
        count / clients
    };
    assert_eq!(ok, expected);
    println!(
        "ENTITY_BENCH {}",
        json!({"name":"edit","mode":mode.name,"rows":rows,"body_bytes":size,
        "clients":clients,"hot":hot,"ok":ok,"false_conflicts":false_conflicts,"true_conflicts":true_conflicts,
        "accepted":distribution(accepted),"rejected":distribution(rejected),"times":times,"patch_bytes":patch_bytes,"read_diagnostics":diagnostics,"write_diagnostics":diag,
        "compact_file_bytes":f.compact_size()})
    );
}

pub fn matrix(app: &'static App, modes: &[Mode]) {
    for mode in modes {
        for (rows, size, n, hot) in [
            (64, 64, 1, false),
            (64, 64, 8, false),
            (64, 64, 8, true),
            (2048, 64, 8, false),
            (64, 8192, 8, false),
        ] {
            workload(app, mode, rows, size, n, hot);
        }
    }
}

pub fn bulk_measure() {
    let mut f = Fixture::new(&APP, 2048, 64);
    let mut costs = meter::Meter::start(&f.counts, ROUNDS);
    let mut lengths = 0;
    for i in 0..ROUNDS {
        let args = SetArgs {
            note: if i < 64 { "a" } else { "b" }.repeat(64),
            bucket: (i % 64).to_string(),
        }
        .encode()
        .unwrap();
        let start = Instant::now();
        let (out, len, _) = f.submit("bulk", &args, &MutationOptions::default());
        assert_eq!(out.unwrap(), Value::Number(32.0));
        costs.observe(start.elapsed());
        lengths += len;
    }
    println!(
        "ENTITY_BENCH {}",
        json!({"name":"sql","rows":2048,"batch":32,"times":costs.finish(&f.counts),"patch_bytes":lengths})
    );
}

// First decide one scoped save. Every measured retry presents the same
// immutable intent. A successful replay proposes zero patch bytes.
pub fn replay(app: &'static App, mode: &Mode) {
    let mut f = Fixture::new(app, 64, 64);
    let (row, rev) = open(&f.engine.reader(), mode.read, 0, mode.name == "global");
    let (args, mut opts) = (mode.prepare)(0, "b".repeat(64), row, rev);
    opts.retry = Some(RetryIdentity {
        identity: ScopedIdentity {
            incarnation: 0,
            epoch: 0,
            intent: vec![77; 32],
        },
        fingerprint: (mode.fingerprint)(mode.save, &args, &opts),
    });
    f.submit(mode.save, &args, &opts).0.unwrap();
    let mut costs = meter::Meter::start(&f.counts, ROUNDS);
    for _ in 0..ROUNDS {
        let start = Instant::now();
        let (out, len, duplicate) = f.submit(mode.save, &args, &opts);
        costs.observe(start.elapsed());
        out.unwrap();
        assert_eq!((len, duplicate), (0, true));
    }
    println!(
        "ENTITY_BENCH {}",
        json!({"name":"replay","mode":mode.name,"times":costs.finish(&f.counts),"patch_bytes":0})
    );
}

// Actual parallel readers and competing worker threads on the single writer.
// Every worker reads before the first save of its wave. Latencies include
// waiting at the gate and for the writer, exactly as observed by that worker.
pub fn parallel(app: &'static App, mode: &Mode, hot: bool) {
    use std::sync::{Barrier, Mutex};
    let f = Fixture::new(app, 64, 64);
    let reader = f.engine.reader();
    let counts = f.counts.clone();
    let writer = Mutex::new(f);
    let gate = Barrier::new(8);
    let mut measurements = meter::Meter::start(&counts, ROUNDS);
    let (mut ok, mut patch_bytes) = (0, 0);
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..8)
            .map(|worker| {
                let (gate, writer, reader) = (&gate, &writer, &reader);
                scope.spawn(move || {
                    let mut costs = Vec::new();
                    for wave in 0..ROUNDS / 8 {
                        gate.wait();
                        let begin = Instant::now();
                        let key = if hot { 0 } else { worker };
                        let (row, revision) = open(reader, mode.read, key, mode.name == "global");
                        let (args, opts) =
                            (mode.prepare)(key, format!("{wave:064}"), row, revision);
                        gate.wait();
                        let (result, bytes, _) =
                            writer.lock().unwrap().submit(mode.save, &args, &opts);
                        costs.push((begin.elapsed(), result, bytes));
                    }
                    costs
                })
            })
            .collect();
        for worker in workers {
            for (elapsed, result, bytes) in worker.join().unwrap() {
                measurements.observe(elapsed);
                patch_bytes += bytes;
                match result {
                    Ok(_) => ok += 1,
                    Err(failure) => mode.check_conflict(&failure),
                }
            }
        }
    });
    let times = measurements.finish(&counts);
    let expected = if mode.name == "ordinary" || (!hot && mode.name != "global") {
        ROUNDS
    } else {
        ROUNDS / 8
    };
    assert_eq!(ok, expected);
    println!(
        "ENTITY_BENCH {}",
        json!({"name":"parallel","clients":8,"hot":hot,"mode":mode.name,
        "true_conflicts":if hot {ROUNDS-ok} else {0},"false_conflicts":if hot {0} else {ROUNDS-ok},
        "times":times,"ok":ok,"patch_bytes":patch_bytes})
    );
}

// Separate common read-only, no-row mutation and ordinary collection writes.
// Each run starts with the same seeded writer and a warmed page cache.
pub fn unprotected() {
    for case in ["plain_read", "no_row_mutation", "ordinary_write"] {
        let mut f = Fixture::new(&APP, 2048, 64);
        let mut costs = meter::Meter::start(&f.counts, ROUNDS);
        let mut total_bytes = 0;
        for i in 0..ROUNDS {
            let id = (i * 61 % 2048) as u32;
            let args = ReadArgs { id }.encode().unwrap();
            let start = Instant::now();
            match case {
                "plain_read" => {
                    let result = f
                        .engine
                        .invoke_query(DB, APP_NAME, "read", &args, &CallOptions::default())
                        .unwrap();
                    std::hint::black_box(result);
                }
                "no_row_mutation" => {
                    let (result, bytes, _) = f.submit("echo", &args, &MutationOptions::default());
                    assert_eq!(u32::decode(result.unwrap()).unwrap(), id);
                    total_bytes += bytes;
                }
                _ => {
                    let args = SaveArgs {
                        id,
                        note: "z".repeat(64),
                    }
                    .encode()
                    .unwrap();
                    let (result, bytes, _) = f.submit("save", &args, &MutationOptions::default());
                    result.unwrap();
                    total_bytes += bytes;
                }
            }
            costs.observe(start.elapsed());
        }
        let times = costs.finish(&f.counts);
        println!(
            "ENTITY_BENCH {}",
            json!({"name":case,"rows":2048,"times":times,"patch_bytes":total_bytes,"compact_file_bytes":f.compact_size()})
        );
    }
}

// Diagnostic pass metering the complete save, from engine admission through
// authoritative apply (or receipt replay). Kept out of timing.
pub fn full_allocation_cost(app: &'static App, modes: &[Mode]) {
    for mode in modes {
        let mut f = Fixture::new(app, 64, 64);
        let mut sample = |outcome| {
            let (draft, revision) = open(&f.engine.reader(), mode.read, 0, mode.name == "global");
            let (args, mut opts) = (mode.prepare)(0, "b".repeat(64), draft, revision);
            if outcome == "replay" {
                opts.retry = Some(RetryIdentity {
                    identity: ScopedIdentity {
                        incarnation: 0,
                        epoch: 0,
                        intent: vec![88; 32],
                    },
                    fingerprint: (mode.fingerprint)(mode.save, &args, &opts),
                });
                f.submit(mode.save, &args, &opts).0.unwrap();
            } else if outcome == "conflict" {
                f.submit(mode.save, &args, &opts).0.unwrap();
            }
            let ((result, bytes, replayed), calls, peak) =
                allocations::count(|| f.submit(mode.save, &args, &opts));
            if outcome == "conflict" {
                mode.check_conflict(&result.unwrap_err());
            } else {
                result.unwrap();
            }
            assert_eq!(replayed, outcome == "replay");
            println!(
                "ENTITY_BENCH {}",
                json!({"name":"allocations","mode":mode.name,"outcome":outcome,"allocations":calls,"heap_peak_bytes":peak,"patch_bytes":bytes})
            );
        };
        sample("success");
        if mode.name != "ordinary" {
            sample("conflict");
        }
        sample("replay");
    }
}

// A CPU-focused control for short point reads; fsync-heavy neighboring tests
// have little wall-clock resolution for this path. Warm every live key twice.
pub fn hot_reads(app: &'static App, query: &str) {
    const LOOKUPS: usize = 32768;
    let f = Fixture::new(app, 2048, 64);
    let args: Vec<_> = (0..2048)
        .map(|id| ReadArgs { id }.encode().unwrap())
        .collect();
    let reader = f.engine.reader();
    let opts = CallOptions::default();
    let read = |i: usize| {
        std::hint::black_box(
            reader
                .invoke_query(DB, APP_NAME, query, &args[i * 61 % 2048], &opts)
                .unwrap(),
        );
    };
    for i in 0..4096 {
        read(i);
    }
    let mut measurements = meter::Meter::start(&f.counts, LOOKUPS);
    for i in 0..LOOKUPS {
        let start = Instant::now();
        read(i);
        measurements.observe(start.elapsed());
    }
    println!(
        "ENTITY_BENCH {}",
        json!({"name":"hot_reads","query":query,"rows":2048,"times":measurements.finish(&f.counts)})
    );
}
