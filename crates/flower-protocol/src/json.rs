//! Conversion between JSON and the guest's bounded, canonical value model.
mod literal;
use flower_sdk::{Value, value::MAX_VALUE_DEPTH};
pub use literal::{parse_json, parse_value, parse_value_object, parse_wire_json};

/// Deserialize application data without interpreting object keys.
pub fn literal_value<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<serde_json::Value, D::Error> {
    use serde::Deserialize;
    literal::Literal::deserialize(d).map(|literal| literal.0)
}

pub(crate) fn present_value<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<serde_json::Value>, D::Error> {
    literal_value(d).map(Some)
}

/// Deserialize optional application data without interpreting object keys.
pub fn optional_value<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<serde_json::Value>, D::Error> {
    use serde::Deserialize;
    Option::<literal::Literal<_>>::deserialize(d).map(|value| value.map(|literal| literal.0))
}

pub fn from_json(json: &serde_json::Value) -> Result<Value, String> {
    convert(json, 0)
}

/// Check a subtree from a decoded envelope at its eventual depth in
/// application data, without cloning it or converting numbers to f64.
pub fn fits_depth(value: &serde_json::Value, depth: usize) -> bool {
    depth <= MAX_VALUE_DEPTH
        && match value {
            serde_json::Value::Array(items) => items.iter().all(|v| fits_depth(v, depth + 1)),
            serde_json::Value::Object(fields) => fields.values().all(|v| fits_depth(v, depth + 1)),
            _ => true,
        }
}

fn convert(json: &serde_json::Value, depth: usize) -> Result<Value, String> {
    if depth > MAX_VALUE_DEPTH {
        return Err("JSON exceeds depth bound".into());
    }
    Ok(match json {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Bool(*b),
        serde_json::Value::Number(n) => Value::Number(
            n.as_f64()
                .filter(|n| n.is_finite())
                .ok_or("nonfinite JSON number")?,
        ),
        serde_json::Value::String(s) => Value::String(s.clone()),
        serde_json::Value::Array(v) => Value::Array(
            v.iter()
                .map(|v| convert(v, depth + 1))
                .collect::<Result<_, _>>()?,
        ),
        serde_json::Value::Object(v) => Value::Object(
            v.iter()
                .map(|(k, v)| Ok((k.clone(), convert(v, depth + 1)?)))
                .collect::<Result<_, String>>()?,
        ),
    })
}
pub fn to_json(value: &Value) -> Result<serde_json::Value, String> {
    let text = value.canonical_json().map_err(|e| e.message)?;
    parse_json(text.as_bytes()).map_err(|e| e.to_string())
}
