//! PostgreSQL 17 operator, portable reader and transfer rehearsal.

pub mod flower;
pub mod inbound;
pub mod latency;
pub mod logical;
pub mod outbound;
pub mod pg;
pub mod pgoutput;
pub mod processes;
pub mod rehearsal;
mod replication;

use anyhow::{Context, Result};
use serde_json::Value;

pub fn text(value: &Value) -> Result<&str> {
    value.as_str().context("expected a string")
}

pub fn number(value: &Value) -> Result<u64> {
    value.as_u64().context("expected an unsigned integer")
}

pub fn array(value: &Value) -> Result<&[Value]> {
    Ok(value.as_array().context("expected a list")?)
}

pub fn extend(mut object: Value, more: Value) -> Value {
    if let (Some(dst), Value::Object(src)) = (object.as_object_mut(), more) {
        dst.extend(src)
    }
    object
}
