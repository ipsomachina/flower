//! Historical A/B driver. Copy this test and entity_bench/ to the base checkout.
extern crate alloc;
#[path = "../../flower-server/tests/write_bench/allocations.rs"]
mod allocations;
#[path = "entity_bench/meter.rs"]
mod meter;
#[path = "entity_bench/workload.rs"]
mod workload;

#[test]
#[ignore = "release A/B measurement using Flower's prepared patch path"]
fn edit_cost() {
    use workload::*;
    matrix(&APP, &[ORDINARY, GLOBAL]);
    matrix(&MANUAL_APP, &[MANUAL_MODE]);
    for hot in [false, true] {
        parallel(&APP, &GLOBAL, hot);
        parallel(&MANUAL_APP, &MANUAL_MODE, hot);
    }
    replay(&APP, &ORDINARY);
    bulk_measure();
    unprotected();
}

#[test]
#[ignore = "allocation diagnostics on the release workload"]
fn allocation_cost() {
    use workload::*;
    full_allocation_cost(&APP, &[ORDINARY, GLOBAL]);
    full_allocation_cost(&MANUAL_APP, &[MANUAL_MODE]);
}

#[test]
#[ignore = "warm steady-state point reads"]
fn warm_point_read_cost() {
    workload::hot_reads(&workload::APP, "read");
}

#[flower_sdk::mutation]
pub fn remove(ctx: &mut flower_sdk::MutationCtx<'_, '_>, id: u32) -> flower_sdk::Result<()> {
    workload::Parcels::delete(ctx, &id)
}

#[test]
fn manual_comparator_binds_distinct_serials_and_rejects_recreated_rows() {
    use flower_engine::engine::MutationOptions;
    use flower_sdk::prelude::*;
    use workload::*;

    // Include a deletion in the comparator only for this correctness check.
    static COMPARATOR: App = App::new(&[&Parcels, &Clock, &SEED, &READ, &MANUAL, &REMOVE]);
    let mut f = Fixture::new(&COMPARATOR, 64, 64);
    let reader = f.engine.reader();
    let open_row = |key| open(&reader, "read", key, false).0;
    let original = open_row(0);
    let submit = |f: &mut Fixture, id, row| {
        let (args, opts) = (MANUAL_MODE.prepare)(id, "x".repeat(64), row, 0);
        f.submit("manual", &args, &opts).0
    };
    assert_eq!(
        submit(&mut f, 0, open_row(1)).unwrap_err().code,
        "manual_conflict"
    );
    let other = open_row(1);
    submit(&mut f, 0, original.clone()).unwrap();
    submit(&mut f, 1, other).unwrap();
    let before_delete = open_row(0);
    f.submit(
        "remove",
        &RemoveArgs { id: 0 }.encode().unwrap(),
        &MutationOptions::default(),
    )
    .0
    .unwrap();
    let recreate = SeedArgs {
        first: 0,
        count: 1,
        note: "x".repeat(64),
    }
    .encode()
    .unwrap();
    f.submit("seed", &recreate, &MutationOptions::default())
        .0
        .unwrap();
    assert_eq!(
        submit(&mut f, 0, original).unwrap_err().code,
        "manual_conflict"
    );
    assert_eq!(
        submit(&mut f, 0, before_delete).unwrap_err().code,
        "manual_conflict"
    );
    submit(&mut f, 0, open_row(0)).unwrap();
}

#[path = "entity_bench/sql_control.rs"]
mod sql_control;
