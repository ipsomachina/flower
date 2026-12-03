//! Version-one call request DTOs. Trust and application contract checks remain host responsibilities.
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CallPrincipal {
    pub subject: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub claims: Option<Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueryRequest<A = Value> {
    pub db: String,
    pub module: String,
    pub name: String,
    pub args: A,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub principal: Option<CallPrincipal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub credentials: Option<Value>,
}
impl QueryRequest {
    pub fn new(
        db: impl Into<String>,
        module: impl Into<String>,
        name: impl Into<String>,
        args: Value,
    ) -> Self {
        Self::with_args(db, module, name, args)
    }
}
impl<A> QueryRequest<A> {
    pub fn with_args(
        db: impl Into<String>,
        module: impl Into<String>,
        name: impl Into<String>,
        args: A,
    ) -> Self {
        Self {
            db: db.into(),
            module: module.into(),
            name: name.into(),
            args,
            principal: None,
            timestamp_ms: None,
            credentials: None,
        }
    }
}
/// Request at the ordinary mutation endpoint, including its optional database guard.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(
    try_from = "WireMutation<A>",
    bound(deserialize = "A: Deserialize<'de>")
)]
pub struct MutationRequest<A = Value> {
    #[serde(flatten)]
    pub call: QueryRequest<A>,
    pub idempotency_key: Option<String>,
    pub expected_revision: Option<u64>,
}

/// Request at [`crate::ENTITY_MUTATION_PATH`]. The validator belongs to the
/// entity the application will select when it executes the call.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(
    try_from = "WireMutation<A>",
    bound(deserialize = "A: Deserialize<'de>")
)]
pub struct EntityMutationRequest<A = Value> {
    #[serde(flatten)]
    pub call: QueryRequest<A>,
    pub idempotency_key: Option<String>,
    pub expected_entity_version: crate::EntityVersion,
}

/// Server-side view of a call. Reading `args` directly lets a host retain
/// exact JSON numeric tokens even when endpoint fields need separate validation.
#[derive(Deserialize)]
pub struct IncomingCall<A, Fields> {
    pub db: String,
    pub module: String,
    pub name: String,
    pub args: A,
    pub principal: Option<CallPrincipal>,
    pub timestamp_ms: Option<u64>,
    pub credentials: Option<Value>,
    #[serde(flatten)]
    pub extra: Fields,
}

impl<A, Fields> IncomingCall<A, Fields> {
    fn into_parts(self) -> (QueryRequest<A>, Fields) {
        (
            QueryRequest {
                db: self.db,
                module: self.module,
                name: self.name,
                args: self.args,
                principal: self.principal,
                timestamp_ms: self.timestamp_ms,
                credentials: self.credentials,
            },
            self.extra,
        )
    }
}

/// Incoming write options prior to endpoint selection and validation.
#[derive(Deserialize)]
pub struct MutationFields {
    pub idempotency_key: Option<String>,
    pub expected_revision: Option<u64>,
    pub expected_entity_version: Option<crate::EntityVersion>,
}

type WireMutation<A> = IncomingCall<A, MutationFields>;

/// A malformed guard or a precondition unsupported by the requested endpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MutationRequestError {
    EntityEndpointRequired,
    VersionRequired,
    IncompatiblePreconditions,
    InvalidVersion,
}

impl std::fmt::Display for MutationRequestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::EntityEndpointRequired => "use /v1/mutate-entity for an entity precondition",
            Self::VersionRequired => "this endpoint requires an entity version",
            Self::IncompatiblePreconditions => {
                "choose either an entity version or a database revision"
            }
            Self::InvalidVersion => "invalid entity version",
        })
    }
}

impl std::error::Error for MutationRequestError {}

impl<A> TryFrom<WireMutation<A>> for MutationRequest<A> {
    type Error = MutationRequestError;

    fn try_from(wire: WireMutation<A>) -> Result<Self, Self::Error> {
        let (call, fields) = wire.into_parts();
        if fields.expected_entity_version.is_some() {
            return Err(MutationRequestError::EntityEndpointRequired);
        }
        Ok(Self {
            call,
            idempotency_key: fields.idempotency_key,
            expected_revision: fields.expected_revision,
        })
    }
}

impl<A> TryFrom<WireMutation<A>> for EntityMutationRequest<A> {
    type Error = MutationRequestError;

    fn try_from(wire: WireMutation<A>) -> Result<Self, Self::Error> {
        let (call, fields) = wire.into_parts();
        let version = fields
            .expected_entity_version
            .ok_or(MutationRequestError::VersionRequired)?;
        if fields.expected_revision.is_some() {
            return Err(MutationRequestError::IncompatiblePreconditions);
        }
        if !version.is_valid() {
            return Err(MutationRequestError::InvalidVersion);
        }
        Ok(Self {
            call,
            idempotency_key: fields.idempotency_key,
            expected_entity_version: version,
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WatchRequest<A = Value> {
    #[serde(flatten)]
    pub call: QueryRequest<A>,
    /// Accept patches against the last delivered frame on this connection.
    #[serde(default)]
    pub deltas: bool,
    /// Optional SSE envelope version the caller understands, independent of patches.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub watch_envelope: Option<u8>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(
    from = "WireStep<A>",
    bound(deserialize = "A: Deserialize<'de> + Default")
)]
pub struct TransactionStep<A = Value> {
    pub db: String,
    pub module: String,
    pub method: String,
    #[serde(default)]
    pub args: A,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(
    from = "WireTransaction<Steps>",
    bound(deserialize = "Steps: Deserialize<'de>")
)]
pub struct TransactionRequest<Steps = Vec<TransactionStep>> {
    pub steps: Steps,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub principal: Option<CallPrincipal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp_ms: Option<u64>,
    pub idempotency_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub credentials: Option<Value>,
}

// The public builders contain only supported fields. Inbound requests also
// distinguish an explicitly supplied caller precondition from extension fields.
// Read args and steps directly so RawValue retains the original numeric input.
#[derive(Deserialize)]
struct WireStep<A> {
    db: String,
    module: String,
    method: String,
    #[serde(default)]
    args: A,
    #[serde(
        default,
        rename = "expected_entity_version",
        deserialize_with = "no_transaction_guard"
    )]
    _entity: (),
    #[serde(
        default,
        rename = "expected_revision",
        deserialize_with = "no_transaction_guard"
    )]
    _database: (),
}
impl<A> From<WireStep<A>> for TransactionStep<A> {
    fn from(step: WireStep<A>) -> Self {
        Self {
            db: step.db,
            module: step.module,
            method: step.method,
            args: step.args,
        }
    }
}

#[derive(Deserialize)]
struct WireTransaction<S> {
    steps: S,
    principal: Option<CallPrincipal>,
    timestamp_ms: Option<u64>,
    idempotency_key: Option<String>,
    credentials: Option<Value>,
    #[serde(
        default,
        rename = "expected_entity_version",
        deserialize_with = "no_transaction_guard"
    )]
    _entity: (),
    #[serde(
        default,
        rename = "expected_revision",
        deserialize_with = "no_transaction_guard"
    )]
    _database: (),
}
impl<S> From<WireTransaction<S>> for TransactionRequest<S> {
    fn from(request: WireTransaction<S>) -> Self {
        Self {
            steps: request.steps,
            principal: request.principal,
            timestamp_ms: request.timestamp_ms,
            idempotency_key: request.idempotency_key,
            credentials: request.credentials,
        }
    }
}
// Transactions pin their participant revisions internally. Refuse an explicit
// single-call precondition before proposing any step. Other extension fields
// keep the existing request semantics.
fn no_transaction_guard<'de, D: serde::Deserializer<'de>>(input: D) -> Result<(), D::Error> {
    match Option::<serde::de::IgnoredAny>::deserialize(input)? {
        None => Ok(()),
        Some(_) => Err(serde::de::Error::custom(
            "transaction calls do not support caller preconditions",
        )),
    }
}
