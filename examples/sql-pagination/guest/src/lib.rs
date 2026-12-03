//! A dispatcher's writes and each courier's independently authorized route.
extern crate alloc;

use alloc::{string::String, vec::Vec};
use flower_sdk::auth::{Access, AuthRequest, Authentication, Authorization, Principal};
use flower_sdk::crypto::hex_encode;
use flower_sdk::{
    App, FlowerType, MutationCtx, QueryCtx, Result, SqlBudget, SqlQuery, Value, collection, export,
    mutation, query,
};

#[derive(FlowerType)]
pub struct Account {
    pub driver: String,
    pub org: String,
}

#[collection(name = "accounts", key = String, value = Account)]
pub struct Accounts;

#[derive(FlowerType)]
pub struct Parcel {
    pub org: String,
    pub driver: String,
    pub priority: u32,
    pub label: String,
}

// The unranked build is the control for measuring ordinary reads and writes.
#[cfg_attr(feature = "ranked", collection(name = "parcels", key = String, value = Parcel,
    index(name = "by_route", fields(org, driver, priority), ranked)))]
#[cfg_attr(not(feature = "ranked"), collection(name = "parcels", key = String, value = Parcel,
    index(name = "by_route", fields(org, driver, priority))))]
pub struct Parcels;

#[derive(FlowerType)]
pub struct RouteRow {
    pub id: String,
    pub priority: u32,
    pub label: String,
}

static ROUTE_PLAN: SqlQuery<Account, RouteRow> = SqlQuery::new(
    "parcels.route",
    "SELECT _key AS id, priority, label FROM parcels
     WHERE org = :org AND driver = :driver ORDER BY priority ASC, _key ASC LIMIT 10000",
    SqlBudget::scan(10_000, 32_000_000, 10_000_000),
);

// Exercise two independent ordering decisions and a global limit smaller
// than the population. Ordinary SQL remains the reference for each plan.
static REVERSE_PLAN: SqlQuery<Account, RouteRow> = SqlQuery::new(
    "parcels.reverse",
    "SELECT _key AS id, priority, label FROM parcels
     WHERE org = :org AND driver = :driver ORDER BY priority DESC, _key DESC LIMIT 50",
    SqlBudget::scan(10_000, 32_000_000, 10_000_000),
);
static MIXED_PLAN: SqlQuery<Account, RouteRow> = SqlQuery::new(
    "parcels.mixed",
    "SELECT _key AS id, priority, label FROM parcels
     WHERE org = :org AND driver = :driver ORDER BY priority DESC, _key ASC LIMIT 50",
    SqlBudget::scan(10_000, 32_000_000, 10_000_000),
);

fn authenticate(
    ctx: &mut QueryCtx<'_, '_>,
    credentials: &Value,
    request: &AuthRequest,
) -> Result<Option<Principal>> {
    if let Some(asserted) = &request.principal {
        return Ok(Some(asserted.clone()));
    }
    let Value::String(secret) = credentials else {
        return Ok(None);
    };
    let digest = hex_encode(&ctx.crypto().sha256(secret.as_bytes())?);
    Accounts::get(ctx, &digest)?
        .map(|account| Principal::new(account.driver, Some(account.org), None))
        .transpose()
}

fn own_route(
    _: &mut QueryCtx<'_, '_>,
    principal: Option<&Principal>,
    args: &Value,
) -> Result<bool> {
    let (Some(principal), Value::Object(args)) = (principal, args) else {
        return Ok(false);
    };
    Ok(matches!((args.get("org"), args.get("driver")),
        (Some(Value::String(org)), Some(Value::String(driver)))
            if principal.tenant.as_ref() == Some(org) && &principal.subject == driver))
}

fn dispatcher(_: &mut QueryCtx<'_, '_>, principal: Option<&Principal>, _: &Value) -> Result<bool> {
    Ok(principal.is_some_and(|p| p.subject == "dispatcher" && p.tenant.is_none()))
}

#[query(http, access = own_route)]
pub fn route(ctx: &mut QueryCtx<'_, '_>, org: String, driver: String) -> Result<Vec<RouteRow>> {
    let params = Account { org, driver };
    #[cfg(feature = "ranked")]
    return ROUTE_PLAN.page(ctx, &params);
    #[cfg(not(feature = "ranked"))]
    ROUTE_PLAN.run(ctx, &params)
}

#[query(http, access = own_route)]
pub fn reverse(ctx: &mut QueryCtx<'_, '_>, org: String, driver: String) -> Result<Vec<RouteRow>> {
    let params = Account { org, driver };
    #[cfg(feature = "ranked")]
    return REVERSE_PLAN.page(ctx, &params);
    #[cfg(not(feature = "ranked"))]
    REVERSE_PLAN.run(ctx, &params)
}

#[query(http, access = own_route)]
pub fn mixed(ctx: &mut QueryCtx<'_, '_>, org: String, driver: String) -> Result<Vec<RouteRow>> {
    let params = Account { org, driver };
    #[cfg(feature = "ranked")]
    return MIXED_PLAN.page(ctx, &params);
    #[cfg(not(feature = "ranked"))]
    MIXED_PLAN.run(ctx, &params)
}

/// The ordinary SQL evaluator supplies an independent access path for tests.
#[query(http, access = own_route)]
pub fn reference(ctx: &mut QueryCtx<'_, '_>, org: String, driver: String) -> Result<Vec<RouteRow>> {
    ROUTE_PLAN.run(ctx, &Account { org, driver })
}

#[mutation(http, access = dispatcher)]
pub fn grant(
    ctx: &mut MutationCtx<'_, '_>,
    digest: String,
    account: Option<Account>,
) -> Result<()> {
    match account {
        Some(account) => Accounts::set(ctx, &digest, &account),
        None => Accounts::delete(ctx, &digest),
    }
}

#[derive(FlowerType)]
pub struct Change {
    pub id: String,
    pub parcel: Option<Parcel>,
}

#[mutation(http, access = dispatcher)]
pub fn update(ctx: &mut MutationCtx<'_, '_>, changes: Vec<Change>) -> Result<()> {
    for change in changes {
        match change.parcel {
            Some(parcel) => Parcels::set(ctx, &change.id, &parcel)?,
            None => Parcels::delete(ctx, &change.id)?,
        }
    }
    Ok(())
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
    &Parcels,
    &ROUTE_PLAN,
    &ROUTE,
    &REVERSE_PLAN,
    &REVERSE,
    &MIXED_PLAN,
    &MIXED,
    &REFERENCE,
    &GRANT,
    &UPDATE,
]);

export!(APP);
