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
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(from = "Incoming<MutationOptions>")]
pub struct MutationRequest {
    #[serde(flatten)]
    pub call: QueryRequest,
    pub idempotency_key: Option<String>,
    pub expected_revision: Option<u64>,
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

/// A page and its optional watch flags share ordinary query authorization.
#[derive(Deserialize)]
#[serde(from = "Incoming<PageOptions>")]
pub struct PageRequest {
    pub call: QueryRequest,
    pub fields: crate::pagination::PageFields,
    pub deltas: bool,
}

#[derive(Deserialize)]
struct PageOptions {
    #[serde(flatten)]
    fields: crate::pagination::PageFields,
    #[serde(default)]
    deltas: bool,
}

impl From<Incoming<PageOptions>> for PageRequest {
    fn from(request: Incoming<PageOptions>) -> Self {
        let (call, options) = request.split();
        Self {
            call,
            fields: options.fields,
            deltas: options.deltas,
        }
    }
}

#[derive(Deserialize)]
struct MutationOptions {
    idempotency_key: Option<String>,
    expected_revision: Option<u64>,
}

impl From<Incoming<MutationOptions>> for MutationRequest {
    fn from(request: Incoming<MutationOptions>) -> Self {
        let (call, options) = request.split();
        Self {
            call,
            idempotency_key: options.idempotency_key,
            expected_revision: options.expected_revision,
        }
    }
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
pub struct TransactionStep {
    pub db: String,
    pub module: String,
    pub method: String,
    #[serde(default, deserialize_with = "crate::json::literal_value")]
    pub args: Value,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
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
