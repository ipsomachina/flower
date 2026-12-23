//! A driver sees just their route. Only the dispatcher can grant access or edit parcels.
extern crate alloc;

use alloc::{string::String, vec::Vec};
use flower_sdk::access::{FieldAccess, Operand, Policy};
use flower_sdk::auth::{Access, AuthRequest, Authentication, Authorization, Principal};
use flower_sdk::{Value, app::Projection, crypto::hex_encode, prelude::*};

#[collection(name = "accounts", key = String, value = String)]
pub struct Accounts;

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

#[derive(FlowerType)]
pub struct Parcel {
    pub driver: String,
    pub label: String,
    pub note: Omittable<Option<String>>,
    pub public_note: bool,
}

fn policy() -> Policy {
    let dispatcher = Operand::subject().eq(Operand::literal("dispatcher"));
    Policy::new()
        .read(
            Operand::row(&["driver"])
                .eq(Operand::subject())
                .or(dispatcher.clone()),
        )
        .write(dispatcher.clone())
        .field(
            "note",
            FieldAccess::new()
                .read(
                    Operand::row(&["public_note"])
                        .eq(Operand::literal(true))
                        .or(dispatcher.clone()),
                )
                .write(dispatcher),
        )
}

#[collection(
    name = "parcels", key = String, value = Parcel, access = policy,
    index(name = "by_driver", fields(driver), types(String)),
)]
pub struct Parcels;

#[mutation(http, access = dispatch)]
pub fn put(
    ctx: &mut MutationCtx<'_, '_>,
    parcel: String,
    driver: String,
    label: String,
    note: Option<String>,
    public_note: bool,
) -> Result<()> {
    Parcels::set(
        ctx,
        &parcel,
        &Parcel {
            driver,
            label,
            note: Omittable::Present(note),
            public_note,
        },
    )
}

#[mutation(http, access = dispatch)]
pub fn assign_batch(
    ctx: &mut MutationCtx<'_, '_>,
    parcels: Vec<String>,
    driver: String,
    label: String,
) -> Result<()> {
    let assignment = Parcel {
        driver,
        label,
        note: Omittable::Present(None),
        public_note: true,
    };
    for parcel in parcels {
        Parcels::set(ctx, &parcel, &assignment)?;
    }
    Ok(())
}

#[mutation(http, access = dispatch)]
pub fn remove(ctx: &mut MutationCtx<'_, '_>, parcel: String) -> Result<()> {
    Parcels::delete(ctx, &parcel)
}

fn owns_route(
    _: &mut QueryCtx<'_, '_>,
    principal: Option<&Principal>,
    args: &Value,
) -> Result<bool> {
    let driver = args
        .as_object()
        .and_then(|a| a.get("driver"))
        .and_then(Value::as_str);
    Ok(principal.is_some_and(|p| Some(p.subject.as_str()) == driver))
}

#[derive(FlowerType)]
pub struct Stop {
    pub parcel: String,
    pub label: String,
    pub note: Omittable<Option<String>>,
}

/// Full-result watch comparison for routes up to 10,000 parcels.
#[query(http, access = owns_route)]
pub fn route(ctx: &mut QueryCtx<'_, '_>, driver: String) -> Result<Vec<Stop>> {
    let page = Parcels::BY_DRIVER.prefix((driver,)).page(ctx, 10_000)?;
    Ok(page
        .rows
        .into_iter()
        .map(|row| Stop {
            parcel: row.key,
            label: row.value.label,
            note: row.value.note,
        })
        .collect())
}

#[query(http, access = owns_route)]
pub fn detail(
    ctx: &mut QueryCtx<'_, '_>,
    driver: String,
    parcel: String,
) -> Result<Option<Parcel>> {
    Ok(Parcels::get(ctx, &parcel)?.filter(|row| row.driver == driver))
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
    &GRANT,
    &PUT,
    &ASSIGN_BATCH,
    &REMOVE,
    &ROUTE,
    &Projection {
        name: "route",
        version: 1,
        collection: "parcels",
        index: "by_driver",
        fields: &["label", "note"],
    },
    &DETAIL,
]);

export!(APP);
