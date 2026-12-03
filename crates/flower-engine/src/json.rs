//! Canonical-JSON text handling (engine side only).
//!
//! Record values and index components use the SDK's canonical renderer.
//! Every engine build decodes this text to the same finite binary64 values.

use flower_sdk::Value;
use flower_sdk::value::MAX_VALUE_DEPTH;

use crate::error::{Error, Result};

/// Parse canonical-JSON text into a value. Duplicate object keys keep the
/// last occurrence; numbers become finite `f64`s (integers beyond the safe
/// range may round); nesting beyond [`MAX_VALUE_DEPTH`] fails.
pub fn parse_value(text: &[u8]) -> Result<Value> {
    flower_protocol::json::parse_canonical(text).map_err(Error::corrupt)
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
            assert_eq!(canonicalize(text).unwrap(), text);
            assert_eq!(
                crate::host::index_components(json, &field)
                    .unwrap()
                    .unwrap(),
                [text]
            );
        }
    }

    #[test]
    fn fractional_numbers_round_trip_at_their_expected_binary64_values() {
        let two = 2.0f64.to_bits();
        for (text, bits) in [
            ("1.9999999999999996170", two - 2),
            ("1.9999999999999998", two - 1),
            ("1.9999999999999999999", two),
            ("2", two),
            ("2.0000000000000004", two + 1),
            ("-0", (-0.0f64).to_bits()),
        ] {
            let value = parse_value(text.as_bytes()).unwrap();
            assert_eq!(value.as_f64().unwrap().to_bits(), bits, "{text}");
            assert_eq!(
                parse_value(&render(&value).unwrap())
                    .unwrap()
                    .as_f64()
                    .unwrap()
                    .to_bits(),
                bits
            );
        }
    }

    #[test]
    fn maximum_depth_binary_key_remains_readable_in_storage() {
        let mut tail = Value::Array(Vec::new());
        for _ in 1..MAX_VALUE_DEPTH - 1 {
            tail = Value::Array(vec![tail]);
        }
        let key = Value::Array(vec![Value::Number(1.5), tail]);
        let operation = Value::Array(vec![Value::from("mod"), Value::from("items"), key.clone()]);
        operation.encode_binary().unwrap();
        let stored = render(&key).unwrap();
        assert_eq!(parse_value(&stored).unwrap(), key);
        assert!(flower_protocol::json::parse_args(&stored).is_err());
        let too_deep = format!(
            "{}1{}",
            "[".repeat(MAX_VALUE_DEPTH + 1),
            "]".repeat(MAX_VALUE_DEPTH + 1)
        );
        assert!(parse_value(too_deep.as_bytes()).is_err());
    }

    #[test]
    fn malformed_text_fails() {
        assert!(parse_value(b"").is_err());
        assert!(parse_value(b"{oops}").is_err());
        assert!(parse_value(b"\xff\xfe").is_err());
        assert!(parse_value(b"1e999").is_err());
    }
}
