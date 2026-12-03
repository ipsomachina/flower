//! Candidate-only extension of the shared historical fixture.
extern crate alloc;
#[path = "../../flower-server/tests/write_bench/allocations.rs"]
mod allocations;
#[path = "entity_bench/meter.rs"]
mod meter;
#[allow(dead_code)]
#[path = "entity_bench/workload.rs"]
mod workload;

use flower_engine::{engine::MutationOptions, retention::request_fingerprint_with_entity};
use flower_sdk::{Versioned, prelude::*};
use workload::{Mode, Parcel, Parcels};

#[query]
pub fn edit(ctx: &mut QueryCtx<'_, '_>, id: u32) -> Result<Option<Versioned<Parcel>>> {
    Parcels::get_versioned(ctx, &id)
}

#[mutation]
pub fn checked(ctx: &mut MutationCtx<'_, '_>, id: u32, note: String) -> Result<()> {
    Parcels::require_version(ctx, &id)?;
    workload::save(ctx, id, note)
}

static APP: App = App::new(&[&workload::COMMON, &EDIT, &CHECKED]);
const GUARDED: Mode = Mode {
    name: "entity",
    read: "edit",
    save: "checked",
    prepare: |id, note, row, _| {
        let version = Versioned::<Parcel>::decode(row).unwrap().version;
        (
            CheckedArgs { id, note }.encode().unwrap(),
            MutationOptions {
                expected_entity_version: Some(version),
                ..Default::default()
            },
        )
    },
    fingerprint: |name, args, opts| {
        request_fingerprint_with_entity(
            "edit",
            name,
            args,
            opts.expected_revision,
            opts.expected_entity_version.as_ref(),
        )
        .unwrap()
    },
};

#[test]
#[ignore = "release measurement of conditional save"]
fn guarded_edit_cost() {
    workload::matrix(&APP, &[GUARDED]);
    for hot in [false, true] {
        workload::parallel(&APP, &GUARDED, hot);
    }
    workload::replay(&APP, &GUARDED);
}

#[test]
#[ignore = "allocation diagnostics on the conditional save"]
fn allocation_cost() {
    workload::full_allocation_cost(&APP, &[GUARDED]);
}

#[test]
#[ignore = "warm steady-state authorized point reads with entity validators"]
fn warm_versioned_reads() {
    workload::hot_reads(&APP, "edit");
}

#[mutation]
pub fn charge(ctx: &mut MutationCtx<'_, '_>, id: u32, note: String) -> Result<u32> {
    Parcels::require_version(ctx, &id)?;
    workload::save(ctx, id, note)?;
    let total = workload::Clock::get(ctx, &0)?.unwrap() + 1;
    workload::Clock::set(ctx, &0, &total)?;
    Ok(total)
}

#[query]
pub fn total(ctx: &mut QueryCtx<'_, '_>, id: u32) -> Result<u32> {
    Ok(workload::Clock::get(ctx, &id)?.unwrap())
}

#[test]
#[ignore = "release measurement of scoped durable decisions and accounting effects"]
fn scoped_edit_cost() {
    use flower_engine::{engine::RetryIdentity, retry::ScopedIdentity};
    use serde_json::json;
    use std::time::Instant;

    static CHARGED: App = App::new(&[&workload::COMMON, &EDIT, &CHARGE, &TOTAL]);
    const SAVES: usize = 96;
    for stale in [false, true] {
        let mut f = workload::Fixture::new(&CHARGED, 64, 64);
        let reader = f.engine.reader();
        let draft =
            || Versioned::<Parcel>::decode(workload::open(&reader, "edit", 0, false).0).unwrap();
        let balance = || u32::decode(workload::open(&reader, "total", 0, false).0).unwrap();
        let original = draft().version;
        if stale {
            let competing = workload::SaveArgs {
                id: 0,
                note: "x".repeat(64),
            }
            .encode()
            .unwrap();
            f.submit("save", &competing, &MutationOptions::default())
                .0
                .unwrap();
            assert_ne!(draft().version, original);
        }
        let initial = balance();
        let mut decided = Vec::with_capacity(SAVES);
        let mut patches = 0;
        let mut accepted = 0;
        let mut rejected = 0;
        let mut costs = meter::Meter::start(&f.counts, SAVES);
        for sequence in 0..SAVES {
            // Success consumes a fresh read. Rejected forms retain their original
            // validator; every new submission still creates a distinct scoped ID.
            let expected = if stale {
                original.clone()
            } else {
                draft().version
            };
            let start = Instant::now();
            let args = ChargeArgs {
                id: 0,
                note: format!("{sequence:064}"),
            }
            .encode()
            .unwrap();
            let mut intent = vec![0; 32];
            intent[..8].copy_from_slice(&(sequence as u64).to_be_bytes());
            let options = MutationOptions {
                retry: Some(RetryIdentity {
                    identity: ScopedIdentity {
                        incarnation: 0,
                        epoch: 0,
                        intent,
                    },
                    fingerprint: request_fingerprint_with_entity(
                        "edit",
                        "charge",
                        &args,
                        None,
                        Some(&expected),
                    )
                    .unwrap(),
                }),
                expected_entity_version: Some(expected),
                ..Default::default()
            };
            let (result, bytes, duplicate) = f.submit("charge", &args, &options);
            costs.observe(start.elapsed());
            assert!(!duplicate);
            assert!(bytes > 0);
            patches += bytes;
            if stale {
                assert_eq!(result.as_ref().unwrap_err().code, "stale_entity");
                rejected += 1;
            } else {
                accepted += 1;
                assert_eq!(
                    u32::decode(result.clone().unwrap()).unwrap(),
                    initial + accepted
                );
            }
            decided.push((args, options, result));
        }
        let times = costs.finish(&f.counts);
        assert_eq!(balance() - initial, accepted);
        let mut replays = meter::Meter::start(&f.counts, SAVES);
        for (args, options, expected) in &decided {
            let start = Instant::now();
            let (result, bytes, duplicate) = f.submit("charge", args, options);
            replays.observe(start.elapsed());
            assert_eq!(result, *expected);
            assert_eq!((bytes, duplicate), (0, true));
        }
        let replays = replays.finish(&f.counts);
        assert_eq!(balance() - initial, accepted);
        println!(
            "ENTITY_BENCH {}",
            json!({"name":"scoped_edit","outcome":if stale {"conflict"} else {"success"},
            "ok":accepted,"true_conflicts":rejected,"charges":balance()-initial,"receipts_replayed":decided.len(),
            "patch_bytes":patches,"times":times,"replays":replays})
        );
    }
}

#[test]
#[ignore = "retained state and access path of detached versioned forms"]
fn detached_form_counters() {
    use flower_engine::engine::CallOptions;
    use serde_json::json;

    const FORMS: usize = 128;
    let f = workload::Fixture::new(&APP, FORMS as u32, 64);
    let reader = f.engine.reader();
    let options = CallOptions::default();
    let args: Vec<_> = (0..FORMS as u32)
        .map(|id| EditArgs { id }.encode().unwrap())
        .collect();
    // These buffers stand for client-owned drafts. Allocate them before metering
    // and keep every form alive. Serializing into them releases the engine view.
    let mut drafts: Vec<_> = (0..FORMS).map(|_| String::with_capacity(512)).collect();
    let mut open_forms = |one_row: bool| {
        let mut points = 0;
        for (i, draft) in drafts.iter_mut().enumerate() {
            let args = &args[if one_row { 0 } else { i }];
            let view = reader.view().unwrap();
            let authorized = view
                .authorize(b"parcels", "edit", "edit", args, &options)
                .unwrap();
            let (value, certificate) = view
                .query_certified(b"parcels", &authorized, args, &options)
                .unwrap();
            let cert = serde_json::to_value(certificate.as_ref()).unwrap();
            assert_eq!(cert["records"].as_array().unwrap().len(), 1);
            assert!(cert["scans"].as_array().unwrap().is_empty());
            assert!(cert["ranges"].as_array().unwrap().is_empty());
            assert_eq!(cert["broad"], false);
            points += 1;
            draft.clear();
            value
                .write_canonical_json(&mut |s| {
                    draft.push_str(s);
                    Ok(())
                })
                .unwrap();
            assert_eq!(draft.capacity(), 512);
        }
        points
    };

    // Warm every distinct row before checking if retained memory grows.
    open_forms(false);
    let revision = reader.revision(b"parcels").unwrap();
    let io = f.counts.snapshot();
    let decisions = reader.decision_memo_stats();
    let query = reader.query_cache_stats();
    let (points, _, _, live) = allocations::count_retained(|| open_forms(false));
    let after = reader.query_cache_stats();
    let access = reader.decision_memo_stats();
    assert_eq!(points, FORMS);
    assert_eq!(live, 0);
    assert_eq!((after.entries, after.bytes), (query.entries, query.bytes));
    assert_eq!(
        (access.entries, access.bytes),
        (decisions.entries, decisions.bytes)
    );
    assert_eq!(f.counts.snapshot(), io);
    assert_eq!(reader.revision(b"parcels").unwrap(), revision);

    // With caching enabled, 128 forms over one row share one ordinary cache entry.
    reader.set_query_cache_bytes(1 << 20);
    open_forms(true);
    let warm = reader.query_cache_stats();
    assert_eq!(warm.entries, 1);
    let (_, _, _, cached_live) = allocations::count_retained(|| open_forms(true));
    let cached = reader.query_cache_stats();
    assert_eq!(cached.hits - warm.hits, FORMS as u64);
    assert_eq!((cached.entries, cached.bytes), (warm.entries, warm.bytes));
    assert_eq!(cached_live, 0);
    assert_eq!(f.counts.snapshot(), io);
    assert_eq!(reader.revision(b"parcels").unwrap(), revision);
    assert!(drafts.iter().all(|draft| draft.contains("e1.")));
    println!(
        "ENTITY_BENCH {}",
        json!({"name":"open_forms","forms":FORMS,
        "distinct_row_points":points,"scans":0,"ranges":0,"broad":0,"retained_native_bytes":live,
        "decision_entries_added":access.entries-decisions.entries,"query_entries_added":after.entries-query.entries,
        "file_reads":0,"file_writes":0,"syncs":0,"revision_delta":0,
        "one_cached_row_entries":cached.entries,"cached_hits":cached.hits-warm.hits,
        "cached_retained_native_bytes":cached_live})
    );
}
