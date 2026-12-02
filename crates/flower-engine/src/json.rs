//! Canonical-JSON text handling (engine side only).
//!
//! Stored record bytes, index components and dependency keys are canonical
//! JSON text. Guests exchange binary [`Value`]s across the ABI, so the host
//! canonicalizes on write ([`Value::canonical_json`]) and parses on read.
//! Parsing normalizes foreign text into values: key order, duplicate keys
//! and integers beyond the safe range follow the rules below rather than
//! failing, because every writer the engine serves produces canonical bytes
//! and anything else is foreign data, never a second canonical form.
//! Record keys are the exception: [`canonicalize_key`] rejects integers
//! beyond the safe range, since rounding would merge distinct keys.
//!
//! [`Value`]: flower_sdk::Value

use flower_sdk::Value;
use flower_sdk::value::MAX_VALUE_DEPTH;

use crate::error::{Error, Result};

/// Parse canonical-JSON text into a value. Duplicate object keys keep the
/// last occurrence; numbers become finite `f64`s (integers beyond the safe
/// range may round); nesting beyond [`MAX_VALUE_DEPTH`] fails.
pub fn parse_value(text: &[u8]) -> Result<Value> {
    let json: serde_json::Value =
        serde_json::from_slice(text).map_err(|_| Error::corrupt("stored bytes are not JSON"))?;
    convert(&json, 0)
}

fn convert(json: &serde_json::Value, depth: usize) -> Result<Value> {
    if depth > MAX_VALUE_DEPTH {
        return Err(Error::corrupt("JSON exceeds depth bound"));
    }
    match json {
        serde_json::Value::Null => Ok(Value::Null),
        serde_json::Value::Bool(flag) => Ok(Value::Bool(*flag)),
        serde_json::Value::Number(number) => {
            let value = number
                .as_f64()
                .ok_or_else(|| Error::corrupt("JSON number is not a finite f64"))?;
            if !value.is_finite() {
                return Err(Error::corrupt("JSON number is not a finite f64"));
            }
            Ok(Value::Number(value))
        }
        serde_json::Value::String(text) => Ok(Value::String(text.clone())),
        serde_json::Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(convert(item, depth + 1)?);
            }
            Ok(Value::Array(out))
        }
        serde_json::Value::Object(map) => {
            let mut out = std::collections::BTreeMap::new();
            for (key, item) in map {
                out.insert(key.clone(), convert(item, depth + 1)?);
            }
            Ok(Value::Object(out))
        }
    }
}

/// Canonicalize JSON text: parse, then render through the SDK's canonical
/// renderer. Foreign key order, spacing and duplicate keys normalize to the
/// canonical bytes; invalid text fails.
pub fn canonicalize(text: &[u8]) -> Result<Vec<u8>> {
    let value = parse_value(text)?;
    value
        .canonical_json()
        .map(String::into_bytes)
        .map_err(|failure| Error::corrupt(format!("cannot canonicalize JSON: {}", failure.message)))
}

/// Whether the linked JSON decoder round-trips the engine's canonical
/// floats. Cargo can unify serde_json features across otherwise separate crates.
pub fn numbers_roundtrip() -> bool {
    static ROUNDTRIP: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ROUNDTRIP.get_or_init(|| {
        match canonicalize(b"1.9999999999999998")
            .expect("valid numeric storage-format probe")
            .as_slice()
        {
            b"2" => false,
            b"1.9999999999999998" => true,
            other => panic!("unrecognized numeric storage format: {other:?}"),
        }
    })
}

/// Render a value to canonical JSON bytes.
pub fn render(value: &Value) -> Result<Vec<u8>> {
    value
        .canonical_json()
        .map(String::into_bytes)
        .map_err(|failure| {
            Error::corrupt(format!("cannot render canonical JSON: {}", failure.message))
        })
}

/// Whether a canonical key fits before rendering it or retaining a dependency.
/// Policy operands can come from the principal and exceed the entire SQL budget.
pub(crate) fn key_fits(value: &Value, limit: usize) -> bool {
    // Every UTF-8 byte in a string expands to at most six JSON bytes. Most
    // scalar record keys therefore need no traversal before their normal render.
    if let Value::String(s) = value
        && limit >= 2
        && s.len() <= (limit - 2) / 6
    {
        return true;
    }
    key_bytes_left(value, limit, 0).is_some()
}

/// Check the same array framing as a materialized key while its parts are
/// still borrowed from the policy operands.
pub(crate) fn key_parts_fit(parts: &[std::borrow::Cow<'_, Value>], limit: usize) -> bool {
    let Some(left) = limit.checked_sub(2 + parts.len().saturating_sub(1)) else {
        return false;
    };
    parts
        .iter()
        .try_fold(left, |left, part| key_bytes_left(part, left, 1))
        .is_some()
}

fn key_bytes_left(value: &Value, limit: usize, depth: usize) -> Option<usize> {
    fn take(left: &mut usize, bytes: usize) -> Option<()> {
        *left = left.checked_sub(bytes)?;
        Some(())
    }
    fn string(left: &mut usize, s: &str) -> Option<()> {
        take(left, 2 + s.len())?;
        for byte in s.bytes() {
            let extra = match byte {
                b'"' | b'\\' | b'\n' | b'\r' | b'\t' | 8 | 12 => 1,
                0..=31 => 5,
                _ => continue,
            };
            take(left, extra)?;
        }
        Some(())
    }
    fn visit(left: &mut usize, value: &Value, depth: usize) -> Option<()> {
        if depth > MAX_VALUE_DEPTH {
            // The canonical renderer rejects this operand without allocating
            // the encoded key; it keeps the ordinary absent-key semantics.
            return Some(());
        }
        match value {
            Value::Null | Value::Bool(true) => take(left, 4),
            Value::Bool(false) => take(left, 5),
            Value::Number(n) => take(left, n.to_string().len()),
            Value::String(s) => string(left, s),
            Value::Array(values) => {
                take(left, 2 + values.len().saturating_sub(1))?;
                values.iter().try_for_each(|v| visit(left, v, depth + 1))
            }
            Value::Object(map) => {
                take(left, 2 + map.len().saturating_sub(1) + map.len())?;
                for (key, v) in map {
                    string(left, key)?;
                    visit(left, v, depth + 1)?;
                }
                Some(())
            }
        }
    }
    let mut left = limit;
    visit(&mut left, value, depth)?;
    Some(left)
}

/// Largest integer an `f64` represents exactly together with its
/// neighbours: `2^53 - 1`.
pub const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

/// Canonicalize record-key text. Unlike stored values, keys never
/// normalize lossily: an integral number outside the safe range would
/// round to the same `f64` as its neighbours, so distinct key texts
/// would collapse onto one stored key. Such keys return `None`; invalid
/// JSON fails like [`canonicalize`].
pub fn canonicalize_key(text: &[u8]) -> Result<Option<Vec<u8>>> {
    let value = parse_value(text)?;
    if !numbers_are_exact(&value) {
        return Ok(None);
    }
    render(&value).map(Some)
}

/// Whether every number inside a value is a fraction or a safe integer.
fn numbers_are_exact(value: &Value) -> bool {
    match value {
        Value::Number(number) => number.fract() != 0.0 || number.abs() <= MAX_SAFE_INTEGER,
        Value::Array(items) => items.iter().all(numbers_are_exact),
        Value::Object(map) => map.values().all(numbers_are_exact),
        Value::Null | Value::Bool(_) | Value::String(_) => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_lookup_key_limits_include_escapes_and_composite_framing() {
        let text = "\0\u{8}\u{c}\n\r\t\"\\é";
        for value in [
            Value::from(text),
            Value::Array(Vec::new()),
            Value::Object(Default::default()),
            Value::Array(vec![
                Value::Number(-0.0),
                Value::Number(f64::MIN_POSITIVE),
                Value::Object(
                    [(
                        text.to_owned(),
                        Value::Array(vec![
                            Value::Null,
                            Value::Bool(true),
                            Value::Bool(false),
                            Value::from(text),
                        ]),
                    )]
                    .into(),
                ),
            ]),
        ] {
            let size = render(&value).unwrap().len();
            assert!(key_fits(&value, size));
            assert!(!key_fits(&value, size - 1));
        }
    }

    #[test]
    fn values_round_trip_canonically() {
        for text in [
            "null",
            "true",
            "42",
            "-17",
            "1.5",
            "\"a\"",
            "[1,\"x\",null]",
            "{\"b\":2,\"a\":[true]}",
        ] {
            let value = parse_value(text.as_bytes()).unwrap();
            let rendered = render(&value).unwrap();
            assert_eq!(parse_value(&rendered).unwrap(), value);
        }
        // Canonical key order.
        assert_eq!(
            canonicalize(b"{\"b\":1,\"a\":2}").unwrap(),
            b"{\"a\":2,\"b\":1}"
        );
    }

    #[test]
    fn signed_zeros_have_distinct_storage_keys_and_index_components() {
        let field = ["rank".to_string()];
        for (text, json) in [
            (b"0".as_slice(), br#"{"rank":0}"#.as_slice()),
            (b"-0", br#"{"rank":-0}"#),
        ] {
            assert_eq!(parse_value(text).unwrap(), Value::Number(0.0));
            assert_eq!(canonicalize_key(text).unwrap().unwrap(), text);
            assert_eq!(
                crate::host::index_components(json, &field)
                    .unwrap()
                    .unwrap(),
                [text]
            );
        }
    }

    #[test]
    fn legacy_fractional_primary_key_can_decode_as_a_nonzero_integer() {
        // Set validates the key after canonicalization and decoding.
        let key = canonicalize_key(b"1.9999999999999996170").unwrap().unwrap();
        let other = canonicalize_key(b"2").unwrap().unwrap();
        assert_ne!(key, other);
        let decoded = parse_value(&key).unwrap();
        match key.as_slice() {
            b"1.9999999999999998" => {
                assert_eq!(decoded, parse_value(&other).unwrap());
                assert!(flower_sdk::schema::v::int().build().is(&decoded));
            }
            // With serde_json/float_roundtrip the fractional key stays distinct.
            b"1.9999999999999996" => assert_eq!(decoded, Value::Number(1.9999999999999996)),
            _ => panic!("unexpected physical key {key:?}"),
        }
    }

    #[test]
    fn malformed_text_fails() {
        assert!(parse_value(b"").is_err());
        assert!(parse_value(b"{oops}").is_err());
        assert!(parse_value(b"\xff\xfe").is_err());
        assert!(parse_value(b"1e999").is_err());
    }

    #[test]
    fn keys_reject_integers_beyond_the_safe_range() {
        assert_eq!(
            canonicalize_key(b"9007199254740991").unwrap(),
            Some(b"9007199254740991".to_vec())
        );
        // 2^53 + 1 and 2^53 round to the same f64: both reject.
        assert_eq!(canonicalize_key(b"9007199254740993").unwrap(), None);
        assert_eq!(canonicalize_key(b"9007199254740992").unwrap(), None);
        assert_eq!(canonicalize_key(b"-9007199254740993").unwrap(), None);
        assert_eq!(canonicalize_key(b"1e300").unwrap(), None);
        assert_eq!(canonicalize_key(b"[\"t\",9007199254740993]").unwrap(), None);
        assert_eq!(canonicalize_key(b"1.5").unwrap(), Some(b"1.5".to_vec()));
        assert!(canonicalize_key(b"{oops}").is_err());
    }
}
