//! Conversion between JSON and the guest's bounded, canonical value model.
use flower_sdk::{Value, value::MAX_VALUE_DEPTH};

pub fn from_json(json: &serde_json::Value) -> Result<Value, String> {
    convert(json, 0)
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
    fn convert(value: &Value, depth: usize) -> Result<serde_json::Value, String> {
        if depth > MAX_VALUE_DEPTH {
            return Err("JSON exceeds depth bound".into());
        }
        Ok(match value {
            Value::Null => serde_json::Value::Null,
            Value::Bool(flag) => (*flag).into(),
            Value::Number(n) => json_number(*n)?,
            Value::String(s) => s.clone().into(),
            Value::Array(values) => serde_json::Value::Array(
                values
                    .iter()
                    .map(|value| convert(value, depth + 1))
                    .collect::<Result<_, _>>()?,
            ),
            Value::Object(fields) => serde_json::Value::Object(
                fields
                    .iter()
                    .map(|(key, value)| Ok((key.clone(), convert(value, depth + 1)?)))
                    .collect::<Result<_, String>>()?,
            ),
        })
    }
    convert(value, 0)
}

// These half-open bounds make float-to-integer casts exact. Keep negative
// zero in the floating variant and full-width integer metadata out of this path.
fn json_number(n: f64) -> Result<serde_json::Value, String> {
    if n < 0.0 && n >= i64::MIN as f64 && n.fract() == 0.0 {
        Ok((n as i64).into())
    } else if n.is_sign_positive() && n < u64::MAX as f64 && n.fract() == 0.0 {
        Ok((n as u64).into())
    } else {
        serde_json::Number::from_f64(n)
            .map(Into::into)
            .ok_or_else(|| "nonfinite JSON number".into())
    }
}

/// Read a rendered Flower application value into a JSON DOM. Number tokens
/// use finite binary64, including a literal `-0`, independently of serde_json
/// features. Protocol metadata such as revisions has its own integer types.
pub fn application_json(text: &[u8]) -> Result<serde_json::Value, String> {
    fn into_json(value: Value) -> Result<serde_json::Value, String> {
        Ok(match value {
            Value::Null => serde_json::Value::Null,
            Value::Bool(flag) => flag.into(),
            Value::String(s) => s.into(),
            Value::Number(n) => json_number(n)?,
            Value::Array(values) => serde_json::Value::Array(
                values
                    .into_iter()
                    .map(into_json)
                    .collect::<Result<_, _>>()?,
            ),
            Value::Object(fields) => serde_json::Value::Object(
                fields
                    .into_iter()
                    .map(|(key, v)| Ok((key, into_json(v)?)))
                    .collect::<Result<_, String>>()?,
            ),
        })
    }
    into_json(parse_canonical(text)?)
}

/// Serialize typed arguments without passing exact integer tokens through a JSON DOM.
/// When a device only has a validated binary intent, its schema is unavailable:
/// integer-valued binary64 operands then retain their full mathematical value.
pub fn argument(value: &Value, schema: Option<Schema>) -> impl serde::Serialize + '_ {
    use serde::ser::{Error as _, Serialize, SerializeMap, SerializeSeq, Serializer};

    struct Argument<'a>(&'a Value, Option<Schema>, usize);
    impl Serialize for Argument<'_> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let Argument(value, mut schema, depth) = *self;
            if depth > MAX_VALUE_DEPTH {
                return Err(S::Error::custom("JSON exceeds depth bound"));
            }
            while let Some(Schema::Nullable { inner }) = schema {
                schema = Some(*inner);
            }
            match value {
                Value::Number(n)
                    if n.is_finite()
                        && (*n < i64::MIN as f64 || *n >= u64::MAX as f64)
                        && matches!(schema, None | Some(Schema::Int { .. })) =>
                {
                    // At this magnitude every finite f64 is integral. Its
                    // shortest spelling can denote a different integer.
                    RawValue::from_string(format!("{n:.0}"))
                        .map_err(S::Error::custom)?
                        .serialize(serializer)
                }
                Value::Array(values) => {
                    let mut seq = serializer.serialize_seq(Some(values.len()))?;
                    for (index, item) in values.iter().enumerate() {
                        seq.serialize_element(&Argument(
                            item,
                            schema.map(|s| element_schema(s, index)),
                            depth + 1,
                        ))?;
                    }
                    seq.end()
                }
                Value::Object(fields) => {
                    let mut map = serializer.serialize_map(Some(fields.len()))?;
                    for (key, item) in fields {
                        map.serialize_entry(
                            key,
                            &Argument(item, schema.map(|s| field_schema(s, key)), depth + 1),
                        )?;
                    }
                    map.end()
                }
                Value::String(s) => serializer.serialize_str(s),
                Value::Bool(b) => serializer.serialize_bool(*b),
                Value::Null => serializer.serialize_unit(),
                Value::Number(n) => json_number(*n)
                    .map_err(S::Error::custom)?
                    .serialize(serializer),
            }
        }
    }
    Argument(value, schema, 0)
}

/// Retain typed argument bytes for persistence or a later reconnect.
pub fn argument_json(value: &Value, schema: Option<Schema>) -> Result<Box<RawValue>, String> {
    serde_json::value::to_raw_value(&argument(value, schema)).map_err(|why| why.to_string())
}

fn element_schema(schema: Schema, index: usize) -> Schema {
    match schema {
        Schema::Tuple { elements } => elements.get(index).copied().unwrap_or(Schema::Json),
        Schema::Array { element } => *element,
        _ => Schema::Json,
    }
}

fn field_schema(schema: Schema, key: &str) -> Schema {
    match schema {
        Schema::Object { fields } => fields
            .iter()
            .find(|f| f.name == key)
            .map_or(Schema::Json, |f| f.schema),
        _ => Schema::Json,
    }
}

/// Decode text against the numeric types of the supplied schema. Other schema
/// checks (including bounds) remain the caller's responsibility.
/// `Schema::Json` requests the ordinary finite binary64 value model.
pub fn parse_typed(text: &[u8], schema: Schema) -> Result<Value, String> {
    decode(text, schema, Mode::Typed)
        .map(|(value, _)| value)
        .map_err(|error| error.message)
}

/// Read SDK-rendered JSON with the same depth contract as `Value::validate`.
/// A binary guest can supply an empty container at the maximum value depth.
/// External textual inputs retain their original JSON parser's nesting limit.
pub fn parse_canonical(text: &[u8]) -> Result<Value, String> {
    decode(text, Schema::Json, Mode::Stored)
        .map(|(value, _)| value)
        .map_err(|error| error.message)
}

/// Check retained call text against the executing definition. The ordinary
/// argument checker still handles shape and bounds. Precision errors have
/// the same structured member/index path as those other argument failures.
pub fn check_integer_args(text: &[u8], schema: Schema, what: &str) -> flower_sdk::Result<()> {
    decode(text, schema, Mode::Check)
        .map(|_| ())
        .map_err(|why| {
            let mut segments = why.segments;
            segments.reverse();
            let mut name = String::from("$");
            for part in &segments {
                match part {
                    Value::String(key)
                        if !key.is_empty()
                            && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') =>
                    {
                        name.push('.');
                        name.push_str(key);
                    }
                    segment => {
                        name.push('[');
                        name.push_str(&segment.canonical_json().expect("field or index"));
                        name.push(']');
                    }
                }
            }
            flower_sdk::schema::SchemaError {
                path: name,
                segments,
                message: why.message,
            }
            .invalid_argument(what)
        })
}

/// Decode call arguments. If a number became an integer different from the
/// supplied decimal, retain the original input until the call schema is known.
pub fn parse_args(text: &[u8]) -> Result<(Value, bool), String> {
    decode(text, Schema::Json, Mode::Detect).map_err(|error| error.message)
}

/// Compare two argument lists' binary values and the integer exactness of each
/// numeric token. This ignores field order and whitespace, preserves both
/// zero signs, and distinguishes 2 from a non-integral source rounded to 2.
pub fn same_arguments(a: &str, b: &str) -> Result<bool, String> {
    if a == b {
        return Ok(true);
    }
    let identity = |raw: &str| {
        let (value, _) =
            decode(raw.as_bytes(), Schema::Json, Mode::Identity).map_err(|why| why.message)?;
        value.encode_binary().map_err(|why| why.message)
    };
    Ok(identity(a)? == identity(b)?)
}

use flower_sdk::schema::Schema;
use serde::Deserialize;
use serde_json::value::RawValue;
use std::collections::BTreeMap;

struct DecodeError {
    segments: Vec<Value>,
    message: String,
}

impl From<serde_json::Error> for DecodeError {
    fn from(error: serde_json::Error) -> Self {
        Self::syntax(error.to_string())
    }
}

impl DecodeError {
    fn syntax(message: impl Into<String>) -> Self {
        Self {
            segments: Vec::new(),
            message: message.into(),
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Stored,
    Typed,
    Detect,
    Check,
    Identity,
}

// A later occurrence of an object member supersedes even its integer error.
// Syntax failures, including nonfinite numbers and invalid strings, fail at once.
type Checked = Result<Value, Vec<Value>>;

fn decode(text: &[u8], schema: Schema, mode: Mode) -> Result<(Value, bool), DecodeError> {
    let mut reader = Reader {
        remaining: text,
        mode,
        rounded: false,
    };
    let value = reader.value(schema, 0)?;
    if reader.peek().is_some() {
        return Err(DecodeError::syntax("trailing JSON data"));
    }
    value
        .map(|v| (v, reader.rounded))
        .map_err(|segments| DecodeError {
            segments,
            message: "expected an exactly representable integer".into(),
        })
}

// serde_json reads scalar tokens (including all JSON string escaping and
// number syntax). Traverse the array/object framing here so a numeric token
// is still borrowed at the point where its schema and path are known.
struct Reader<'a> {
    remaining: &'a [u8],
    mode: Mode,
    rounded: bool,
}

impl<'a> Reader<'a> {
    fn peek(&mut self) -> Option<u8> {
        while matches!(self.remaining.first(), Some(b' ' | b'\r' | b'\n' | b'\t')) {
            self.remaining = &self.remaining[1..];
        }
        self.remaining.first().copied()
    }

    fn take(&mut self, byte: u8) -> bool {
        if self.peek() != Some(byte) {
            return false;
        }
        self.remaining = &self.remaining[1..];
        true
    }

    fn expect(&mut self, byte: u8) -> Result<(), DecodeError> {
        if self.take(byte) {
            Ok(())
        } else {
            Err(DecodeError::syntax(format!(
                "expected `{}` in JSON",
                char::from(byte)
            )))
        }
    }

    fn scalar<T: Deserialize<'a>>(&mut self) -> Result<T, DecodeError> {
        let mut stream = serde_json::Deserializer::from_slice(self.remaining).into_iter::<T>();
        let value = stream
            .next()
            .ok_or_else(|| DecodeError::syntax("missing JSON token"))??;
        self.remaining = &self.remaining[stream.byte_offset()..];
        Ok(value)
    }

    #[inline]
    fn small_integer(&mut self) -> Option<f64> {
        let negative = self.remaining.first() == Some(&b'-');
        let mut i = usize::from(negative);
        let first = *self.remaining.get(i)?;
        let mut number: u64 = 0;
        let start = i;
        while let Some(&b) = self.remaining.get(i) {
            if !b.is_ascii_digit() {
                break;
            }
            // Every integer with at most fifteen decimal digits is exact.
            if i - start == 15 {
                return None;
            }
            number = number * 10 + u64::from(b - b'0');
            i += 1;
        }
        if i == start
            || (first == b'0' && i - start != 1)
            || matches!(self.remaining.get(i), Some(b'e' | b'E' | b'.'))
        {
            return None;
        }
        self.remaining = &self.remaining[i..];
        Some(if negative {
            -(number as f64)
        } else {
            number as f64
        })
    }

    fn number(&self, n: f64, rounded_integer: bool) -> Value {
        if self.mode == Mode::Identity {
            // All source numbers are wrapped. An array in the original document
            // cannot collide with this pair, whose first slot is a bare number.
            Value::Array(vec![Value::Number(n), Value::Bool(rounded_integer)])
        } else {
            Value::Number(n)
        }
    }

    fn value(&mut self, mut schema: Schema, depth: usize) -> Result<Checked, DecodeError> {
        while let Schema::Nullable { inner } = schema {
            schema = *inner;
        }
        let first = self.peek();
        // Value counts enclosing containers, including for an empty leaf. At
        // textual admission retain serde_json's original limit of 127 containers.
        if depth > MAX_VALUE_DEPTH
            || (self.mode != Mode::Stored
                && matches!(first, Some(b'[' | b'{'))
                && depth + 1 >= MAX_VALUE_DEPTH)
        {
            return Err(DecodeError::syntax("JSON exceeds depth bound"));
        }
        Ok(Ok(match first {
            Some(b'[') => return self.array(schema, depth),
            Some(b'{') => return self.object(schema, depth),
            Some(b'"') => Value::String(self.scalar()?),
            Some(b'n') => {
                self.scalar::<()>()?;
                Value::Null
            }
            Some(b't' | b'f') => Value::Bool(self.scalar()?),
            Some(b'-' | b'0'..=b'9') => {
                if let Some(number) = self.small_integer() {
                    return Ok(Ok(self.number(number, false)));
                }
                let raw = self.scalar::<&RawValue>()?.get();
                let n = raw
                    .parse::<f64>()
                    .map_err(|_| DecodeError::syntax("invalid number"))?;
                if !n.is_finite() {
                    return Err(DecodeError::syntax("nonfinite JSON number"));
                }
                let integer = matches!(schema, Schema::Int { .. });
                let detect =
                    (self.mode == Mode::Detect && !self.rounded) || self.mode == Mode::Identity;
                let rounded = (integer || (detect && n % 1.0 == 0.0))
                    && !flower_sdk::typed::exact_integer_token(raw, n);
                if integer && rounded {
                    return Ok(Err(Vec::new()));
                }
                self.rounded |= rounded;
                self.number(n, rounded)
            }
            _ => return Err(DecodeError::syntax("expected a JSON value")),
        }))
    }

    fn array(&mut self, schema: Schema, depth: usize) -> Result<Checked, DecodeError> {
        self.remaining = &self.remaining[1..];
        let mut values = Vec::new();
        let mut error = None;
        if !self.take(b']') {
            for index in 0.. {
                let item_schema = element_schema(schema, index);
                match self.value(item_schema, depth + 1)? {
                    Err(mut path) if error.is_none() => {
                        path.push(Value::Number(index as f64));
                        error = Some(path);
                    }
                    Ok(value) if self.mode != Mode::Check => values.push(value),
                    _ => {}
                }
                if self.take(b']') {
                    break;
                }
                self.expect(b',')?;
            }
        }
        Ok(error.map_or_else(|| Ok(Value::Array(values)), Err))
    }

    fn object(&mut self, schema: Schema, depth: usize) -> Result<Checked, DecodeError> {
        self.remaining = &self.remaining[1..];
        let mut values = BTreeMap::new();
        let mut errors = BTreeMap::new();
        if !self.take(b'}') {
            loop {
                let key: String = self.scalar()?;
                self.expect(b':')?;
                let item_schema = field_schema(schema, &key);
                match self.value(item_schema, depth + 1)? {
                    Err(path) => {
                        errors.insert(key, path);
                    }
                    Ok(value) => {
                        if !errors.is_empty() {
                            errors.remove(&key);
                        }
                        if self.mode != Mode::Check {
                            values.insert(key, value);
                        }
                    }
                }
                if self.take(b'}') {
                    break;
                }
                self.expect(b',')?;
            }
        }
        Ok(match errors.pop_first() {
            Some((key, mut path)) => {
                path.push(Value::String(key));
                Err(path)
            }
            None => Ok(Value::Object(values)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flower_sdk::{
        FlowerType,
        typed::{DecimalI64, DecimalU64},
    };

    #[test]
    fn original_decimal_survives_until_an_integer_contract_is_known() {
        let shape = <(i64, f64)>::SCHEMA;
        let two = 2.0f64.to_bits();
        for (text, rounded, retain, integer) in [
            ("1.9999999999999996170", two - 2, false, false),
            ("1.9999999999999998", two - 1, false, false),
            ("1.9999999999999999999", two, true, false),
            ("2.0000000000000004", two + 1, false, false),
            ("2e0", two, false, true),
            ("20000e-4", two, false, true),
            ("-0", (-0.0f64).to_bits(), false, true),
            ("-1e-9999", (-0.0f64).to_bits(), true, false),
            ("0.1", 0.1f64.to_bits(), false, false),
            (
                "9007199254740991",
                9007199254740991f64.to_bits(),
                false,
                true,
            ),
            (
                "9007199254740993",
                9007199254740992f64.to_bits(),
                true,
                false,
            ),
            (
                "18446744073709551615",
                18446744073709551616f64.to_bits(),
                true,
                false,
            ),
        ] {
            let raw = format!("[0,{text}]");
            let (value, needs_schema) = parse_args(raw.as_bytes()).unwrap();
            assert_eq!(needs_schema, retain, "{text}");
            assert_eq!(
                value.as_array().unwrap()[1].as_f64().unwrap().to_bits(),
                rounded,
                "{text}"
            );
            assert_eq!(parse_typed(raw.as_bytes(), shape).unwrap(), value);
            let raw = format!("[{text},0]");
            assert_eq!(
                parse_typed(raw.as_bytes(), shape).is_ok(),
                integer,
                "{text}"
            );
        }
        // Number-looking text, escaped delimiters and the signed zero that
        // triggers token inspection must leave an ordinary call unmarked.
        assert!(
            !parse_args(br#"{"12.34e1":"\"9007199254740993\\", "z":-0}"#)
                .unwrap()
                .1
        );
    }

    #[test]
    fn an_unbounded_integer_still_requires_exact_binary64_representation() {
        let int = flower_sdk::schema::v::int().build();
        let raw = b"1000000000000000019884624838656"; // exact integer represented by 1e30
        let number = parse_typed(raw, int).unwrap();
        assert_eq!(number, Value::Number(1e30));
        assert!(int.is(&number));
        assert!(!i64::SCHEMA.is(&number));
        assert!(parse_typed(b"1e30", int).is_err());
        assert!(!parse_args(raw).unwrap().1);
        assert!(parse_args(b"1e30").unwrap().1);
    }

    #[test]
    fn reserved_looking_members_are_objects_and_zeros_keep_their_sign() {
        let raw =
            br#"{"$serde_json::private::Number":[0,-0],"$serde_json::private::RawValue":1.5}"#;
        let (value, ambiguous) = parse_args(raw).unwrap();
        assert!(!ambiguous);
        let fields = value.as_object().unwrap();
        let zeros = fields["$serde_json::private::Number"].as_array().unwrap();
        assert_eq!(zeros[0].as_f64().unwrap().to_bits(), 0);
        assert_eq!(zeros[1].as_f64().unwrap().to_bits(), (-0.0f64).to_bits());
        assert_eq!(fields["$serde_json::private::RawValue"], Value::Number(1.5));
    }

    #[test]
    fn serde_scalar_syntax_and_json_container_delimiters_are_required() {
        for raw in [
            "\t{\"a\" : [true,false,null,-0.01e+2]}\n",
            "[]",
            "{}",
            "-0",
            "123456789012345",
            "1234567890123456",
        ] {
            assert!(parse_args(raw.as_bytes()).is_ok(), "{raw}");
        }
        for raw in [
            "01",
            "-01",
            "0.",
            ".5",
            "1e",
            "0x10",
            "+1",
            "1 2",
            "[1,]",
            "[1 2]",
            "{0:1}",
            "{\"s\",1}",
            "{\"a\":null,}",
            "[truefalse]",
            "false\u{000c}",
        ] {
            assert!(parse_args(raw.as_bytes()).is_err(), "{raw}");
        }
    }

    #[test]
    fn original_precision_obeys_last_member_wins_and_reports_its_path() {
        use flower_sdk::schema::{Field, Schema};
        const SHAPE: Schema = Schema::Object {
            fields: &[Field {
                name: "key",
                schema: <(String, i32)>::SCHEMA,
                optional: false,
            }],
        };
        let valid = br#"{"key":["a",1.9999999999999999999],"key":["b",2]}"#;
        let invalid = br#"{"key":["b",2],"key":["a",1.9999999999999999999]}"#;
        assert_eq!(
            parse_typed(valid, SHAPE).unwrap(),
            parse_args(valid).unwrap().0
        );
        assert!(check_integer_args(valid, SHAPE, "args").is_ok());
        assert!(parse_typed(invalid, SHAPE).is_err());
        let error = check_integer_args(invalid, SHAPE, "args").unwrap_err();
        assert_eq!(error.code, flower_sdk::error::codes::INVALID_ARGUMENT);
        let details = error.details.unwrap();
        assert_eq!(
            details.as_object().unwrap()["path"],
            Value::Array(vec![Value::from("key"), Value::Number(1.0)])
        );
    }

    #[test]
    fn a_raw_integer_leaf_cannot_reset_the_document_depth_budget() {
        let shape = <(i32,)>::SCHEMA;
        for (containers, ok) in [
            (MAX_VALUE_DEPTH - 1, true),
            (MAX_VALUE_DEPTH, false),
            (MAX_VALUE_DEPTH + 1, false),
        ] {
            let raw = format!("{}1{}", "[".repeat(containers), "]".repeat(containers));
            assert_eq!(parse_typed(raw.as_bytes(), Schema::Json).is_ok(), ok);
            assert_eq!(parse_typed(raw.as_bytes(), shape).is_ok(), ok);
        }
        for raw in ["1e9999", "[1e9999]", r#""\uD800""#, "[1,]", "0 garbage"] {
            assert!(parse_typed(raw.as_bytes(), i32::SCHEMA).is_err(), "{raw}");
        }
    }

    #[test]
    fn exact_decimal_strings_retain_the_full_integer_range() {
        let shape = <(DecimalI64, DecimalU64)>::SCHEMA;
        for signed in [i64::MIN.to_string(), i64::MAX.to_string()] {
            let raw = format!(r#"["{signed}","{}"]"#, u64::MAX);
            let (s, u) =
                <(DecimalI64, DecimalU64)>::decode(parse_typed(raw.as_bytes(), shape).unwrap())
                    .unwrap();
            assert_eq!(s.0.to_string(), signed);
            assert_eq!(u.0, u64::MAX);
        }
        for text in [
            r#"["9223372036854775808","0"]"#,
            r#"["0","18446744073709551616"]"#,
        ] {
            assert!(!shape.is(&parse_typed(text.as_bytes(), shape).unwrap()));
        }
    }

    #[test]
    fn public_integer_numbers_use_the_exact_signed_and_unsigned_wire_ranges() {
        for n in [
            i64::MIN as f64,
            (i64::MIN as f64).next_up(),
            1_000_000_000_000_000_128.0,
            -1_000_000_000_000_000_128.0,
            (u64::MAX as f64).next_down(),
        ] {
            let wire = to_json(&Value::Number(n)).unwrap();
            assert_eq!(wire.to_string(), format!("{n:.0}"));
        }
        for n in [(i64::MIN as f64).next_down(), u64::MAX as f64, -0.0, 0.5] {
            let wire = to_json(&Value::Number(n)).unwrap();
            assert_eq!(
                from_json(&wire).unwrap().as_f64().unwrap().to_bits(),
                n.to_bits()
            );
        }
    }

    #[test]
    fn intent_comparison_checks_precision_per_argument_and_ignores_member_order() {
        let first = r#"{"x":[2.000000000000000001,-0],"y":2}"#;
        assert!(same_arguments(first, r#"{"y":2e0,"x":[1.9999999999999999999,-0.0]}"#).unwrap());
        assert!(!same_arguments(first, r#"{"y":2.000000000000000001,"x":[2,-0]}"#).unwrap());
        assert!(!same_arguments(first, r#"{"y":2,"x":[2.000000000000000001,0]}"#).unwrap());
    }

    #[test]
    fn typed_integer_arguments_emit_the_exact_decimal_at_every_magnitude() {
        use flower_sdk::schema::v;
        const SHAPE: Schema = v::object(&[v::field(
            "$serde_json::private::Number",
            v::nullable(&v::array(&v::tuple(&[
                v::int().build(),
                v::number().build(),
            ]))),
        )]);
        for n in [
            1_000_000_000_000_000_128.0,
            -1_000_000_000_000_000_128.0,
            (1u128 << 100) as f64,
            f64::MAX,
            -0.0,
        ] {
            let item = Value::Array(vec![Value::Number(n), Value::Number(n)]);
            let value = Value::Object(
                [(
                    "$serde_json::private::Number".into(),
                    Value::Array(vec![item]),
                )]
                .into(),
            );
            let raw = argument_json(&value, Some(SHAPE)).unwrap();
            let float = to_json(&Value::Number(n)).unwrap().to_string();
            let integer = if n == 0.0 {
                float.clone()
            } else {
                format!("{n:.0}")
            };
            assert_eq!(
                raw.get(),
                format!(r#"{{"$serde_json::private::Number":[[{integer},{float}]]}}"#)
            );
            assert_eq!(parse_typed(raw.get().as_bytes(), SHAPE).unwrap(), value);
            let offline = argument_json(&value, None).unwrap();
            assert_eq!(parse_typed(offline.get().as_bytes(), SHAPE).unwrap(), value);
        }
    }

    #[test]
    fn value_and_wire_numbers_preserve_all_finite_bits() {
        // Exercise the subnormal/normal boundary, each exponent and extreme
        // magnitudes. Expected bits come from the source, including signed zero.
        for exponent in 0u64..2047 {
            for mantissa in [0, 1, 0x7_6543_210f_edcb, (1 << 52) - 1] {
                for sign in [0, 1 << 63] {
                    let bits = sign | (exponent << 52) | mantissa;
                    let value = Value::Number(f64::from_bits(bits));
                    let text = value.canonical_json().unwrap();
                    let wire = to_json(&value).unwrap();
                    let parsed = parse_typed(text.as_bytes(), f64::SCHEMA).unwrap();
                    assert_eq!(parsed.as_f64().unwrap().to_bits(), bits, "{text}");
                    assert_eq!(
                        from_json(&wire).unwrap().as_f64().unwrap().to_bits(),
                        bits,
                        "{wire}"
                    );
                }
            }
        }
    }
}
