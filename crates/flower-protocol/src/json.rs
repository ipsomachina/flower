//! Conversion between JSON and the guest's bounded, canonical value model.
mod integers;
mod literal;
use flower_sdk::{Value, value::MAX_VALUE_DEPTH};
pub use integers::{
    argument_source, check_integer_args, needs_integer_source, transaction_sources,
};
pub use literal::{literal_object, parse_json, parse_value, parse_value_object, parse_wire_json};

/// Read a typed wire or journal record. Its application fields use
/// [`literal_value`] to enforce their own nesting limit. Leave room for
/// framing, including an outbox entry, record and nested retry failure.
pub fn decode_record<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> serde_json::Result<T> {
    let error = match serde_json::from_slice(bytes) {
        Ok(record) => return Ok(record),
        Err(error) if error.is_syntax() => error,
        Err(error) => return Err(error),
    };
    // serde_json counts the envelope towards its recursion limit. Bound
    // all containers (including flattened options and recursive errors)
    // before retrying. Decode the original bytes to retain duplicate-field
    // checks and the distinction between literal keys and numbers.
    const MAX_RECORD_DEPTH: usize = MAX_VALUE_DEPTH + 8;
    let mut depth = 0usize;
    let mut input = bytes.iter();
    while let Some(byte) = input.next() {
        match byte {
            b'"' => {
                while let Some(byte) = input.next() {
                    match byte {
                        b'"' => break,
                        b'\\' => {
                            input.next();
                        }
                        _ => {}
                    }
                }
            }
            b'[' | b'{' => {
                depth += 1;
                if depth > MAX_RECORD_DEPTH {
                    return Err(error);
                }
            }
            b']' | b'}' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    let mut decoder = serde_json::Deserializer::from_slice(bytes);
    decoder.disable_recursion_limit();
    let record = T::deserialize(&mut decoder)?;
    decoder.end()?;
    Ok(record)
}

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
