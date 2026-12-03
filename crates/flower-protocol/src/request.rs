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
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MutationRequest<A = Value> {
    #[serde(flatten)]
    pub call: QueryRequest<A>,
    pub idempotency_key: Option<String>,
    pub expected_revision: Option<u64>,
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
pub struct TransactionStep<A = Value> {
    pub db: String,
    pub module: String,
    pub method: String,
    #[serde(default)]
    pub args: A,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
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
