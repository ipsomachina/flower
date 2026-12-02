//! Test guest for the browser SDK. A dispatcher assigns parcels and grants
//! short-lived test accounts access. Drivers only see their own route.

extern crate alloc;

use alloc::{string::String, vec::Vec};
use flower_sdk::auth::{Access, AuthRequest, Authentication, Authorization, Principal};
use flower_sdk::crypto::hex_encode;
use flower_sdk::{
    App, FlowerType, MethodCtx, MutationCtx, QueryCtx, Result, Value, collection, export, fail,
    mutation, query,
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
    let Value::String(token) = credentials else {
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

static AUTH: Authorization = Authorization {
    authenticate: Authentication::Callback(authenticate),
    default: Access::Authenticated,
    sessions: Access::Authenticated,
    methods: &[],
};

static APP: App = App::new(&[&AUTH, &Accounts, &Assignments, &GRANT, &ASSIGN, &MY_ROUTE]);

export!(APP);
