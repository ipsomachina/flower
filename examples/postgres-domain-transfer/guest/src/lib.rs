//! A delivery is a permanent business identity. The replaceable plan, durable
//! decision overlay and immutable command receipts have separate lifetimes.
extern crate alloc;

use flower_sdk::auth::{Access, Authentication, Authorization, Principal};
use flower_sdk::queue::{EnqueueOptions, TypedQueue};
use flower_sdk::{
    App, Component, FlowerType, MutationCtx, QueryCtx, ReadCtx, Result, Value, collection, fail,
    mutation, query,
};

mod authority;
mod inbound;
use authority::*;
use inbound::*;

const BATCH: u32 = 64;

#[derive(Clone, Debug, FlowerType)]
struct State {
    generation: String,
    source: String,
    snapshot: String,
    position: String,
    phase: String,
    reason: String,
    authority: String,
    /// Immutable recipient binding, including across planning rebuilds.
    #[flower(default)]
    adoption: String,
    epoch: u32,
    serial: u32,
}

impl Default for State {
    fn default() -> Self {
        Self {
            generation: String::new(),
            source: String::new(),
            snapshot: String::new(),
            position: String::new(),
            phase: "empty".into(),
            reason: String::new(),
            authority: "postgres".into(),
            adoption: String::new(),
            epoch: 0,
            serial: 0,
        }
    }
}

impl State {
    fn load(ctx: &mut impl ReadCtx) -> Result<Self> {
        Ok(Control::get(ctx, &"domain".into())?.unwrap_or_default())
    }

    fn save(&self, ctx: &mut MutationCtx<'_, '_>) -> Result<()> {
        Control::set(ctx, &"domain".into(), self)
    }

    fn check(&self, generation: &str) -> Result<()> {
        if self.generation != generation {
            return Err(fail(
                "STALE_GENERATION",
                "Read status and use the matching generation",
            ));
        }
        Ok(())
    }

    fn check_source_open(&self) -> Result<()> {
        if self.authority == "fenced" || self.authority == "retired" {
            return Err(fail(
                "FENCED",
                "Planning writes are fenced at the handback boundary",
            ));
        }
        Ok(())
    }

    fn phase(&self, allowed: &[&str]) -> Result<()> {
        if !allowed.contains(&self.phase.as_str()) {
            return Err(fail(
                "WRONG_PHASE",
                format!("Domain phase is {}", self.phase),
            ));
        }
        Ok(())
    }

    fn bind_adoption(&mut self, adoption: String) -> Result<()> {
        check_id(&adoption, 256)?;
        let expected = if self.adoption.is_empty() {
            &self.generation
        } else {
            &self.adoption
        };
        if expected != &adoption {
            return Err(fail(
                "WRONG_ADOPTION",
                "The first adoption must match this generation; later calls must match its original binding",
            ));
        }
        self.adoption = adoption;
        Ok(())
    }

    fn next_decision(&mut self) -> Result<()> {
        self.serial = self
            .serial
            .checked_add(1)
            .ok_or_else(|| fail("LIMIT", "Command serial exhausted the v1 range"))?;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, FlowerType)]
struct Plan {
    id: String,
    route: Option<String>,
    stops: String,
}

#[derive(Clone, Debug, PartialEq, FlowerType)]
struct Receipt {
    id: String,
    command_id: String,
    version: i32,
}

#[collection(name = "control", key = String, value = State)]
struct Control;
#[collection(name = "plans", key = String, value = Plan)]
struct Plans;
#[collection(name = "decisions", key = String, value = Receipt)]
struct Decisions;
#[collection(name = "commands", key = String, value = Receipt)]
struct Commands;

#[derive(Clone, FlowerType)]
struct DeliveryEvent {
    adoption: String,
    receipt: Receipt,
}

static EVENTS: TypedQueue<DeliveryEvent> = TypedQueue::new("delivery_events");

fn check_id(id: &str, max_bytes: usize) -> Result<()> {
    if id.is_empty() || id.len() > max_bytes || id.contains('\0') {
        return Err(fail(
            "INVALID_ID",
            format!("Expected 1 to {max_bytes} UTF-8 bytes without NUL"),
        ));
    }
    Ok(())
}

fn check_limit(limit: u32) -> Result<()> {
    if !(1..=BATCH).contains(&limit) {
        return Err(fail("LIMIT", "Page size must be between 1 and 64"));
    }
    Ok(())
}

fn operator(_: &mut QueryCtx<'_, '_>, principal: Option<&Principal>, _: &Value) -> Result<bool> {
    Ok(principal.is_some_and(|p| p.subject == "operator"))
}

fn delivery(_: &mut QueryCtx<'_, '_>, principal: Option<&Principal>, _: &Value) -> Result<bool> {
    Ok(principal.is_some_and(|p| p.subject == "delivery"))
}

static AUTH: Authorization = Authorization {
    authenticate: Authentication::Gateway,
    default: Access::Check(operator),
    sessions: Access::Authenticated,
    methods: &[],
};

#[query(name = "status", http)]
fn status(ctx: &mut QueryCtx<'_, '_>) -> Result<State> {
    State::load(ctx)
}

static PARTS: &[&dyn Component] = &[
    &AUTH,
    &Control,
    &Plans,
    &Commands,
    &Decisions,
    &EVENTS,
    &STATUS,
    &BEGIN,
    &PRUNE,
    &COPY,
    &COPIED,
    &PUBLISH,
    &APPLY,
    &INVALIDATE,
    &IMPORT_RECEIPTS,
    &MARK,
    &ENABLE,
    &FENCE,
    &RETIRE,
    &ROWS,
    &RECEIPTS,
];

static APP: App = App::new(PARTS);
flower_sdk::export!(APP);

#[cfg(test)]
mod tests {
    use super::*;
    use flower_sdk::abi::{InvocationKind, invoke_native};
    use flower_sdk::auth::AUTHORIZE;

    fn authorized(method: &str, subject: Option<&str>) -> bool {
        let principal = subject
            .map(|subject| {
                Principal::new(subject.to_string(), None, None)
                    .unwrap()
                    .encode()
                    .unwrap()
            })
            .unwrap_or(Value::Null);
        let request = Value::Object(
            [
                ("method".into(), Value::from(method)),
                ("args".into(), Value::Null),
                ("credentials".into(), Value::Null),
                ("principal".into(), principal),
            ]
            .into(),
        );
        let input = Value::Array(vec![Value::from(AUTHORIZE), request])
            .encode_binary()
            .unwrap();
        let reply = invoke_native(&APP, InvocationKind::Query as u32, &input);
        let Value::Array(envelope) = Value::decode_binary(&reply).unwrap() else {
            panic!("Expected an authorization response envelope")
        };
        match &envelope[0] {
            Value::String(tag) if tag == "ok" => true,
            Value::String(tag) if tag == "error" => false,
            invalid => panic!("Unexpected authorization status: {invalid:?}"),
        }
    }

    #[test]
    fn administrative_methods_and_delivery_have_separate_roles() {
        for method in [
            "begin",
            "copy",
            "copied",
            "publish",
            "apply",
            "invalidate",
            "prune",
            "import_receipts",
            "enable",
            "fence",
            "retire",
            "status",
            "rows",
            "receipts",
        ] {
            assert!(authorized(method, Some("operator")), "{method}");
            assert!(!authorized(method, Some("delivery")), "{method}");
            assert!(!authorized(method, None), "{method}");
        }
        assert!(authorized("mark", Some("delivery")));
        assert!(!authorized("mark", Some("operator")));
        assert!(!authorized("mark", None));
    }

    #[test]
    fn adoption_is_immutable_across_seeding_and_activation() {
        let mut state = State {
            generation: "original".into(),
            ..State::default()
        };
        assert_eq!(
            state.bind_adoption("unrelated".into()).unwrap_err().code,
            "WRONG_ADOPTION"
        );
        assert!(state.adoption.is_empty());
        state.bind_adoption("original".into()).unwrap();
        state.generation = "rebuilt".into();
        state.bind_adoption("original".into()).unwrap();
        assert_eq!(
            state.bind_adoption("rebuilt".into()).unwrap_err().code,
            "WRONG_ADOPTION"
        );
        assert_eq!(state.adoption, "original");
    }
}
