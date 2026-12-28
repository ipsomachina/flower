//! Test guest for the browser SDK. A dispatcher assigns parcels and grants
//! short-lived test accounts access. Drivers only see their own route.

extern crate alloc;

use alloc::{collections::BTreeSet, string::String, vec::Vec};
use flower_route_model::{
    Action, Delivery, DeliveryError, Snapshot, View, deliver, search, valid_id,
};
use flower_sdk::auth::{Access, AuthRequest, Authentication, Authorization, Principal};
use flower_sdk::crypto::hex_encode;
use flower_sdk::typed::DecimalU64;
use flower_sdk::{
    App, FlowerError, FlowerType, MethodCtx, MutationCtx, QueryCtx, Result, Value, collection,
    export, fail, fail_with, mutation, query,
};

#[collection(name = "accounts", key = String, value = String)]
pub struct Accounts;

#[derive(FlowerType)]
pub struct Assignment {
    pub driver: String,
}

#[collection(
    name = "assignments", key = String, value = Assignment,
    index(name = "by_driver", fields(driver), types(String)),
)]
pub struct Assignments;

// Every page watches this driver's generation, even when a change leaves
// the visible prefix untouched. Keep it after the last parcel departs.
#[collection(name = "route_versions", key = String, value = DecimalU64)]
pub struct RouteVersions;

fn advance_route(ctx: &mut MutationCtx<'_, '_>, driver: &String) -> Result<()> {
    let DecimalU64(version) = RouteVersions::get(ctx, driver)?.unwrap_or(DecimalU64(0));
    let next = version
        .checked_add(1)
        .ok_or_else(|| fail("ROUTE_VERSION_EXHAUSTED", "route version exhausted"))?;
    RouteVersions::set(ctx, driver, &DecimalU64(next))
}

fn authenticate(
    ctx: &mut QueryCtx<'_, '_>,
    credentials: &Value,
    request: &AuthRequest,
) -> Result<Option<Principal>> {
    if let Some(asserted) = &request.principal {
        return Ok(Some(asserted.clone()));
    }
    let token = match credentials {
        Value::String(token) => Some(token.as_str()),
        Value::Object(object) => object.get("bearer").and_then(Value::as_str),
        _ => None,
    };
    let Some(token) = token else {
        return Ok(None);
    };
    let digest = hex_encode(&ctx.crypto().sha256(token.as_bytes())?);
    Accounts::get(ctx, &digest)?
        .map(|name| Principal::new(name, None, None))
        .transpose()
}

fn dispatch(_: &mut QueryCtx<'_, '_>, principal: Option<&Principal>, _: &Value) -> Result<bool> {
    Ok(principal.is_some_and(|p| p.subject == "dispatcher"))
}

#[mutation(http, access = dispatch)]
pub fn grant(ctx: &mut MutationCtx<'_, '_>, digest: String, driver: Option<String>) -> Result<()> {
    match driver {
        Some(name) => Accounts::set(ctx, &digest, &name),
        None => Accounts::delete(ctx, &digest),
    }
}

#[mutation(http, access = dispatch)]
pub fn assign(ctx: &mut MutationCtx<'_, '_>, parcel: String, driver: String) -> Result<()> {
    assign_batch(ctx, vec![parcel], driver)
}

/// A dispatcher can prepare multiple parcels with the same assignment.
#[mutation(http, access = dispatch)]
pub fn assign_batch(
    ctx: &mut MutationCtx<'_, '_>,
    parcels: Vec<String>,
    driver: String,
) -> Result<()> {
    if !valid_id(&driver) {
        return Err(fail("INVALID_ARGUMENT", "invalid driver ID"));
    }
    let assignment = Assignment { driver };
    let mut previous = BTreeSet::new();
    let mut changed = false;
    for parcel in parcels {
        if !valid_id(&parcel) {
            return Err(fail("INVALID_ARGUMENT", "invalid parcel ID"));
        }
        if let Some(old) = Assignments::get(ctx, &parcel)? {
            if old.driver == assignment.driver {
                continue;
            }
            previous.insert(old.driver);
        }
        Assignments::set(ctx, &parcel, &assignment)?;
        changed = true;
    }
    if changed {
        advance_route(ctx, &assignment.driver)?;
        for driver in previous {
            advance_route(ctx, &driver)?;
        }
    }
    Ok(())
}

#[derive(FlowerError)]
pub enum DeliveryFailure {
    #[flower(code = "INVALID_DELIVERY")]
    Invalid,
    #[flower(code = "PARCEL_REASSIGNED")]
    Reassigned,
    #[flower(code = "DRIVER_REQUIRED")]
    DriverRequired,
    #[flower(code = "DRIVER_CHANGED")]
    DriverChanged,
    #[flower(code = "DELIVERY_WRITE_FAILED")]
    WriteFailed,
}

#[collection(name = "delivery_proofs", key = (String, String), value = Delivery)]
pub struct Proofs;

// Counters are independent of the stored proof. Even an identical second
// delivery of a re-assigned parcel increments both counters again.
#[collection(name = "deliveries_by_parcel", key = (String, String), value = u64)]
pub struct ParcelCounts;

#[collection(name = "deliveries_by_driver", key = String, value = u64)]
pub struct DriverCounts;

#[mutation(http)]
pub fn mark_delivered(
    ctx: &mut MutationCtx<'_, '_>,
    parcel: String,
    intent: String,
    driver: String,
) -> core::result::Result<Delivery, DeliveryFailure> {
    let failed = |_| DeliveryFailure::WriteFailed;
    let action = Action {
        parcel,
        intent,
        driver,
    };
    let driver = ctx
        .principal()
        .map_err(failed)?
        .ok_or(DeliveryFailure::DriverRequired)?
        .subject;
    let assigned = Assignments::get(ctx, &action.parcel).map_err(failed)?;
    let proof = deliver(
        &driver,
        assigned.as_ref().map(|row| row.driver.as_str()),
        &action,
    )
    .map_err(|error| match error {
        DeliveryError::Invalid => DeliveryFailure::Invalid,
        DeliveryError::DriverChanged => DeliveryFailure::DriverChanged,
        DeliveryError::Reassigned => DeliveryFailure::Reassigned,
    })?;
    // Read the current assignment and write the effect in the same mutation.
    Assignments::delete(ctx, &proof.parcel).map_err(failed)?;
    advance_route(ctx, &driver).map_err(failed)?;
    let per_parcel = (proof.parcel.clone(), driver.clone());
    let count = ParcelCounts::get(ctx, &per_parcel)
        .map_err(failed)?
        .unwrap_or(0);
    ParcelCounts::set(ctx, &per_parcel, &(count + 1)).map_err(failed)?;
    let total = DriverCounts::get(ctx, &driver)
        .map_err(failed)?
        .unwrap_or(0);
    DriverCounts::set(ctx, &driver, &(total + 1)).map_err(failed)?;
    let key = (driver, proof.intent.clone());
    Proofs::set(ctx, &key, &proof).map_err(failed)?;
    Ok(proof)
}

#[query(http)]
pub fn delivery_proof(ctx: &mut QueryCtx<'_, '_>, intent: String) -> Result<Option<Delivery>> {
    let driver = ctx
        .principal()?
        .ok_or_else(|| fail("UNAUTHENTICATED", "driver required"))?;
    Proofs::get(ctx, &(driver.subject, intent))
}

#[derive(FlowerType)]
pub struct DeliveryEvidence {
    pub parcel: String,
    pub intent: String,
    pub driver: String,
    pub assigned_here: bool,
}

// The query token dates this read. It can be much newer than the delivery,
// so also read the current assignment in the same authenticated snapshot.
#[query(http)]
pub fn delivery_evidence(
    ctx: &mut QueryCtx<'_, '_>,
    intent: String,
) -> Result<Option<DeliveryEvidence>> {
    let Some(proof) = delivery_proof(ctx, intent)? else {
        return Ok(None);
    };
    let assigned_here = Assignments::get(ctx, &proof.parcel)?
        .is_some_and(|assignment| assignment.driver == proof.driver);
    Ok(Some(DeliveryEvidence {
        parcel: proof.parcel,
        intent: proof.intent,
        driver: proof.driver,
        assigned_here,
    }))
}

// Low-level guest failures can share a code with Flower's routing advice.
#[mutation(http)]
pub fn refuse_transfer(ctx: &mut MutationCtx<'_, '_>, parcel: String) -> Result<()> {
    let _ = ctx;
    Err(fail_with(
        "partition_moved",
        "Parcel belongs to a different delivery area",
        Value::String(parcel),
    ))
}

#[query(http, access = dispatch)]
pub fn delivery_count(ctx: &mut QueryCtx<'_, '_>, parcel: String, driver: String) -> Result<u64> {
    Ok(ParcelCounts::get(ctx, &(parcel, driver))?.unwrap_or(0))
}

#[query(http, access = dispatch)]
pub fn driver_count(ctx: &mut QueryCtx<'_, '_>, driver: String) -> Result<u64> {
    Ok(DriverCounts::get(ctx, &driver)?.unwrap_or(0))
}

// The engine's maximum rows per index scan, independent of route length.
const MAX_SCAN_LIMIT: u32 = 10_000;

#[derive(FlowerType)]
pub struct RoutePage {
    pub driver: String,
    pub parcels: Vec<String>,
    pub version: DecimalU64,
    pub cursor: Option<String>,
}

#[query(http)]
pub fn route_page(
    ctx: &mut QueryCtx<'_, '_>,
    limit: u32,
    after: Option<String>,
    expected_driver: Option<String>,
) -> Result<RoutePage> {
    let driver = ctx
        .principal()?
        .ok_or_else(|| fail("UNAUTHENTICATED", "driver required"))?
        .subject;
    // A grant can change between requests, before the live watch reports
    // reauthorization. Never apply the first driver's cursor to a new range.
    if expected_driver.is_some_and(|expected| expected != driver) {
        return Err(fail("DRIVER_CHANGED", "route driver changed"));
    }
    if !(1..=MAX_SCAN_LIMIT).contains(&limit) {
        return Err(fail(
            "INVALID_ARGUMENT",
            "route page limit must be between 1 and 10000",
        ));
    }
    let version = RouteVersions::get(ctx, &driver)?.unwrap_or(DecimalU64(0));
    let mut range = Assignments::BY_DRIVER.prefix((driver.clone(),));
    if let Some(cursor) = after {
        range = range.after(&cursor);
    }
    let page = range.page(ctx, limit)?;
    Ok(RoutePage {
        driver,
        parcels: page.rows.into_iter().map(|row| row.key).collect(),
        version,
        cursor: page.cursor,
    })
}

#[query(http)]
pub fn my_route(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<String>> {
    Ok(route_snapshot(ctx)?.parcels)
}

#[query(http)]
pub fn route_snapshot(ctx: &mut QueryCtx<'_, '_>) -> Result<Snapshot> {
    // All reads share this query's snapshot. A full final page may still
    // supply a cursor, so only an absent cursor proves completeness.
    let mut after = None;
    let mut parcels = Vec::new();
    loop {
        let page = route_page(ctx, MAX_SCAN_LIMIT, after, None)?;
        parcels.extend(page.parcels);
        after = page.cursor;
        if after.is_none() {
            return Ok(Snapshot {
                driver: page.driver,
                parcels,
                complete: true,
            });
        }
    }
}

#[query(http)]
pub fn search_route(ctx: &mut QueryCtx<'_, '_>, prefix: String) -> Result<View> {
    search(&route_snapshot(ctx)?, &[], &prefix)
        .ok_or_else(|| fail("INVALID_ARGUMENT", "invalid route"))
}

// A scoped access rule runs on reads, watch deliveries and receipt replays.
#[collection(name = "parcel_editors", key = (String, String), value = bool)]
pub struct ParcelEditors;
#[collection(name = "parcel_notes", key = String, value = String)]
pub struct ParcelNotes;
#[collection(name = "parcel_saves", key = String, value = u32)]
pub struct ParcelSaves;

fn can_edit(
    ctx: &mut QueryCtx<'_, '_>,
    principal: Option<&Principal>,
    args: &Value,
) -> Result<bool> {
    let (Some(principal), Value::Object(args)) = (principal, args) else {
        return Ok(false);
    };
    let Some(Value::String(parcel)) = args.get("parcel") else {
        return Ok(false);
    };
    Ok(ParcelEditors::get(ctx, &(parcel.clone(), principal.subject.clone()))?.unwrap_or(false))
}

#[mutation(http, access = dispatch)]
pub fn parcel_editor(
    ctx: &mut MutationCtx<'_, '_>,
    parcel: String,
    driver: String,
    allowed: bool,
) -> Result<()> {
    ParcelEditors::set(ctx, &(parcel, driver), &allowed)
}

#[mutation(http, access = dispatch)]
pub fn replace_note(
    ctx: &mut MutationCtx<'_, '_>,
    parcel: String,
    note: Option<String>,
) -> Result<()> {
    match note {
        Some(note) => ParcelNotes::set(ctx, &parcel, &note),
        None => ParcelNotes::delete(ctx, &parcel),
    }
}

#[query(http, access = can_edit)]
pub fn open_note(
    ctx: &mut QueryCtx<'_, '_>,
    parcel: String,
) -> Result<Option<flower_sdk::Versioned<String>>> {
    ParcelNotes::get_versioned(ctx, &parcel)
}

#[mutation(http, access = can_edit)]
pub fn save_note(ctx: &mut MutationCtx<'_, '_>, parcel: String, note: String) -> Result<()> {
    ParcelNotes::require_version(ctx, &parcel)?;
    ParcelNotes::set(ctx, &parcel, &note)?;
    let count = ParcelSaves::get(ctx, &parcel)?.unwrap_or(0);
    ParcelSaves::set(ctx, &parcel, &(count + 1))
}

#[query(http, access = dispatch)]
pub fn save_count(ctx: &mut QueryCtx<'_, '_>, parcel: String) -> Result<u32> {
    Ok(ParcelSaves::get(ctx, &parcel)?.unwrap_or(0))
}

static AUTH: Authorization = Authorization {
    authenticate: Authentication::Callback(authenticate),
    default: Access::Authenticated,
    sessions: Access::Authenticated,
    methods: &[],
};

static APP: App = App::new(&[
    &AUTH,
    &Accounts,
    &Assignments,
    &RouteVersions,
    &Proofs,
    &ParcelCounts,
    &DriverCounts,
    &ParcelEditors,
    &ParcelNotes,
    &ParcelSaves,
    &PARCEL_EDITOR,
    &REPLACE_NOTE,
    &OPEN_NOTE,
    &SAVE_NOTE,
    &SAVE_COUNT,
    &GRANT,
    &ASSIGN,
    &ASSIGN_BATCH,
    &MARK_DELIVERED,
    &DELIVERY_PROOF,
    &DELIVERY_EVIDENCE,
    &REFUSE_TRANSFER,
    &DELIVERY_COUNT,
    &DRIVER_COUNT,
    &MY_ROUTE,
    &ROUTE_PAGE,
    &ROUTE_SNAPSHOT,
    &SEARCH_ROUTE,
]);

export!(APP);
