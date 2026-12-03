//! Test guest for the browser SDK. A dispatcher assigns parcels and grants
//! short-lived test accounts access. Drivers only see their own route.

extern crate alloc;

use alloc::{string::String, vec::Vec};
use flower_sdk::auth::{Access, AuthRequest, Authentication, Authorization, Principal};
use flower_sdk::crypto::hex_encode;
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
    Assignments::set(ctx, &parcel, &Assignment { driver })
}

/// A dispatcher can prepare multiple parcels with the same assignment.
#[mutation(http, access = dispatch)]
pub fn assign_batch(
    ctx: &mut MutationCtx<'_, '_>,
    parcels: Vec<String>,
    driver: String,
) -> Result<()> {
    for parcel in parcels {
        Assignments::set(
            ctx,
            &parcel,
            &Assignment {
                driver: driver.clone(),
            },
        )?;
    }
    Ok(())
}

#[derive(FlowerType)]
pub struct Delivery {
    pub parcel: String,
    pub intent: String,
    pub driver: String,
}

#[derive(FlowerError)]
pub enum DeliveryFailure {
    #[flower(code = "PARCEL_REASSIGNED")]
    Reassigned,
    #[flower(code = "DRIVER_REQUIRED")]
    DriverRequired,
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
) -> core::result::Result<Delivery, DeliveryFailure> {
    let failed = |_| DeliveryFailure::WriteFailed;
    let driver = ctx
        .principal()
        .map_err(failed)?
        .ok_or(DeliveryFailure::DriverRequired)?
        .subject;
    let assigned = Assignments::get(ctx, &parcel).map_err(failed)?;
    if !assigned.is_some_and(|assignment| assignment.driver == driver) {
        return Err(DeliveryFailure::Reassigned);
    }
    // Read the current assignment and write the effect in the same mutation.
    Assignments::delete(ctx, &parcel).map_err(failed)?;
    let per_parcel = (parcel.clone(), driver.clone());
    let count = ParcelCounts::get(ctx, &per_parcel)
        .map_err(failed)?
        .unwrap_or(0);
    ParcelCounts::set(ctx, &per_parcel, &(count + 1)).map_err(failed)?;
    let total = DriverCounts::get(ctx, &driver)
        .map_err(failed)?
        .unwrap_or(0);
    DriverCounts::set(ctx, &driver, &(total + 1)).map_err(failed)?;
    let key = (driver.clone(), intent.clone());
    let proof = Delivery {
        driver,
        intent,
        parcel,
    };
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

#[query(http)]
pub fn my_route(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<String>> {
    let driver = ctx
        .principal()?
        .ok_or_else(|| fail("UNAUTHENTICATED", "driver required"))?;
    let page = Assignments::BY_DRIVER
        .prefix((driver.subject,))
        .page(ctx, 100)?;
    Ok(page.rows.into_iter().map(|row| row.key).collect())
}

/// A complete Wasm query result for the live-watch browser benchmark. Changing
/// one assignment flips a sparse value, the order, or every value in one commit.
#[derive(FlowerType)]
pub struct WatchRow {
    pub id: u32,
    pub label: String,
    pub delivered: bool,
}

#[query(http, access = dispatch)]
pub fn watch_rows(ctx: &mut QueryCtx<'_, '_>, parcel: String) -> Result<Vec<WatchRow>> {
    let scenario = Assignments::get(ctx, &parcel)?.map(|row| row.driver);
    let scenario = scenario.as_deref();
    const ROWS: u32 = 1_024;
    Ok((0..ROWS)
        .map(|index| {
            let id = if scenario == Some("reorder") {
                ROWS - 1 - index
            } else {
                index
            };
            WatchRow {
                id,
                label: alloc::format!("Parcel {id:04} awaiting delivery at the sorting depot"),
                delivered: scenario == Some("dense")
                    || (scenario == Some("sparse") && id == ROWS / 2),
            }
        })
        .collect())
}

/// Sparse numeric edits whose exact binary64 values are visible to a snapshot reader.
#[query(http, access = dispatch)]
pub fn watch_numbers(ctx: &mut QueryCtx<'_, '_>, parcel: String) -> Result<Vec<f64>> {
    let changed = Assignments::get(ctx, &parcel)?.is_some();
    let mut values = alloc::vec![0.0; 128];
    if changed {
        values[0] = -0.0;
        values[1] = 1.9999999999999998;
    }
    Ok(values)
}

type NumericKey = (
    flower_sdk::typed::DecimalI64,
    flower_sdk::typed::DecimalU64,
    i64,
    f64,
);

#[collection(name = "numeric_keys", key = NumericKey, value = (f64, u32))]
pub struct NumericKeys;

#[mutation(http, access = dispatch)]
pub fn change_numeric_key(
    ctx: &mut MutationCtx<'_, '_>,
    key: NumericKey,
    marker: Option<u32>,
) -> Result<Option<(f64, u32)>> {
    match marker {
        Some(marker) => NumericKeys::set(ctx, &key, &(key.3, marker))?,
        None => NumericKeys::delete(ctx, &key)?,
    }
    NumericKeys::get(ctx, &key)
}

#[query(http, access = dispatch)]
pub fn read_numeric_key(ctx: &mut QueryCtx<'_, '_>, key: NumericKey) -> Result<Option<(f64, u32)>> {
    NumericKeys::get(ctx, &key)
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
    &REFUSE_TRANSFER,
    &DELIVERY_COUNT,
    &DRIVER_COUNT,
    &MY_ROUTE,
    &WATCH_ROWS,
    &WATCH_NUMBERS,
    &NumericKeys,
    &CHANGE_NUMERIC_KEY,
    &READ_NUMERIC_KEY,
]);

export!(APP);
