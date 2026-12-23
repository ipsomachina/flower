//! Version-one call request DTOs. Trust and application contract checks remain host responsibilities.
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CallPrincipal {
    pub subject: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    #[serde(
        default,
        deserialize_with = "crate::json::optional_value",
        skip_serializing_if = "Option::is_none"
    )]
    pub claims: Option<Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueryRequest {
    pub db: String,
    pub module: String,
    pub name: String,
    #[serde(deserialize_with = "crate::json::literal_value")]
    pub args: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub principal: Option<CallPrincipal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp_ms: Option<u64>,
    #[serde(
        default,
        deserialize_with = "crate::json::optional_value",
        skip_serializing_if = "Option::is_none"
    )]
    pub credentials: Option<Value>,
}
impl QueryRequest {
    pub fn new(
        db: impl Into<String>,
        module: impl Into<String>,
        name: impl Into<String>,
        args: Value,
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
#[serde(try_from = "WireMutation")]
pub struct MutationRequest {
    #[serde(flatten)]
    pub call: QueryRequest,
    pub idempotency_key: Option<String>,
    pub expected_revision: Option<u64>,
}

/// Request at [`crate::ENTITY_MUTATION_PATH`]. The validator belongs to the
/// entity the application will select when it executes the call.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(try_from = "WireMutation")]
pub struct EntityMutationRequest {
    #[serde(flatten)]
    pub call: QueryRequest,
    pub idempotency_key: Option<String>,
    pub expected_entity_version: crate::EntityVersion,
}

#[derive(Deserialize)]
/// Request fields before endpoint-specific validation and error reporting.
#[serde(transparent)]
pub struct WireMutation(Incoming<MutationOptions>);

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

impl TryFrom<WireMutation> for MutationRequest {
    type Error = MutationRequestError;

    fn try_from(fields: WireMutation) -> Result<Self, Self::Error> {
        let (call, fields) = fields.0.split();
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

impl TryFrom<WireMutation> for EntityMutationRequest {
    type Error = MutationRequestError;

    fn try_from(fields: WireMutation) -> Result<Self, Self::Error> {
        let (call, fields) = fields.0.split();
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
#[serde(from = "Incoming<WatchOptions>")]
pub struct WatchRequest {
    #[serde(flatten)]
    pub call: QueryRequest,
    pub deltas: bool,
}

// Deserialize the call fields directly. Flattening the whole QueryRequest
// buffers its JSON in Serde, losing the distinction between an arbitrary-
// precision number and a real object with the same key. Only the scalar
// options can safely go through that buffer.
#[derive(Deserialize)]
struct Incoming<Options> {
    db: String,
    module: String,
    name: String,
    #[serde(deserialize_with = "crate::json::literal_value")]
    args: Value,
    principal: Option<CallPrincipal>,
    timestamp_ms: Option<u64>,
    #[serde(default, deserialize_with = "crate::json::optional_value")]
    credentials: Option<Value>,
    #[serde(flatten)]
    options: Options,
}

impl<Options> Incoming<Options> {
    fn split(self) -> (QueryRequest, Options) {
        let call = QueryRequest {
            db: self.db,
            module: self.module,
            name: self.name,
            args: self.args,
            principal: self.principal,
            timestamp_ms: self.timestamp_ms,
            credentials: self.credentials,
        };
        (call, self.options)
    }
}

#[derive(Deserialize)]
struct MutationOptions {
    idempotency_key: Option<String>,
    expected_revision: Option<u64>,
    expected_entity_version: Option<crate::EntityVersion>,
}

#[derive(Deserialize)]
struct WatchOptions {
    #[serde(default)]
    deltas: bool,
}

impl From<Incoming<WatchOptions>> for WatchRequest {
    fn from(request: Incoming<WatchOptions>) -> Self {
        let (call, options) = request.split();
        Self {
            call,
            deltas: options.deltas,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(from = "WireStep")]
pub struct TransactionStep {
    pub db: String,
    pub module: String,
    pub method: String,
    #[serde(default, deserialize_with = "crate::json::literal_value")]
    pub args: Value,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(from = "WireTransaction")]
pub struct TransactionRequest {
    pub steps: Vec<TransactionStep>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub principal: Option<CallPrincipal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp_ms: Option<u64>,
    pub idempotency_key: Option<String>,
    #[serde(
        default,
        deserialize_with = "crate::json::optional_value",
        skip_serializing_if = "Option::is_none"
    )]
    pub credentials: Option<Value>,
}

// The public builders contain only supported fields. Inbound requests also
// distinguish an explicitly supplied caller precondition from extension fields.
#[derive(Deserialize)]
struct WireStep {
    db: String,
    module: String,
    method: String,
    #[serde(default, deserialize_with = "crate::json::literal_value")]
    args: Value,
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
impl From<WireStep> for TransactionStep {
    fn from(step: WireStep) -> Self {
        Self {
            db: step.db,
            module: step.module,
            method: step.method,
            args: step.args,
        }
    }
}

#[derive(Deserialize)]
struct WireTransaction {
    steps: Vec<TransactionStep>,
    principal: Option<CallPrincipal>,
    timestamp_ms: Option<u64>,
    idempotency_key: Option<String>,
    #[serde(default, deserialize_with = "crate::json::optional_value")]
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
impl From<WireTransaction> for TransactionRequest {
    fn from(request: WireTransaction) -> Self {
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
