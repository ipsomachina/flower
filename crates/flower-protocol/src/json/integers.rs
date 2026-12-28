//! Preserve decimal input for the executing schema when rounding could
//! otherwise make an inexact integer look valid. Application objects keep
//! literal field names, including serde_json's private marker names.
use flower_sdk::{
    Value,
    schema::{Schema, SchemaError},
    typed::{MAX_SAFE_INTEGER, exact_integer_token},
};
use serde::{Deserialize, de::IgnoredAny};
use std::{borrow::Cow, collections::BTreeMap};

/// One level of a JSON container with each value borrowed verbatim.
enum Children<'a> {
    Object(BTreeMap<Cow<'a, str>, &'a [u8]>),
    Array(Vec<&'a [u8]>),
}

// A literal "$serde_json::private::RawValue" can be the first member
// of an ordinary object. RawValue rejects containers with such a member.
// Ask serde_json to skip one JSON value and retain its exact input range.
struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn trim(&mut self) -> &'a [u8] {
        while matches!(self.0.first(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.0 = &self.0[1..];
        }
        self.0
    }

    fn take(&mut self, byte: u8) -> bool {
        if self.trim().first() != Some(&byte) {
            return false;
        }
        self.0 = &self.0[1..];
        true
    }

    fn read<T: Deserialize<'a>>(&mut self) -> Option<T> {
        let mut tokens = serde_json::Deserializer::from_slice(self.0).into_iter::<T>();
        let token = tokens.next()?.ok()?;
        self.0 = &self.0[tokens.byte_offset()..];
        Some(token)
    }

    fn child(&mut self) -> Option<&'a [u8]> {
        let start = self.trim();
        self.read::<IgnoredAny>()?;
        Some(&start[..start.len() - self.0.len()])
    }
}

impl<'a> Children<'a> {
    // The input has already passed request limits, JSON validation and depth checks.
    // Keep the final occurrence of a member, just like the literal decoder.
    fn parse(json: &'a [u8]) -> Option<Self> {
        #[derive(Deserialize)]
        struct Key<'a>(#[serde(borrow)] Cow<'a, str>);

        let mut input = Cursor(json);
        let children = if input.take(b'{') {
            let mut fields = BTreeMap::new();
            if !input.take(b'}') {
                loop {
                    let Key(key) = input.read()?;
                    if !input.take(b':') {
                        return None;
                    }
                    fields.insert(key, input.child()?);
                    if !input.take(b',') {
                        break;
                    }
                }
                input.take(b'}').then_some(())?;
            }
            Children::Object(fields)
        } else {
            input.take(b'[').then_some(())?;
            let mut items = Vec::new();
            if !input.take(b']') {
                loop {
                    items.push(input.child()?);
                    if !input.take(b',') {
                        break;
                    }
                }
                input.take(b']').then_some(())?;
            }
            Children::Array(items)
        };
        input.trim().is_empty().then_some(children)
    }
}

/// A small integral JSON token is decoded directly as i64/u64. Only a
/// larger integer or a floating-point token rounded to a whole number can
/// cross an integer boundary. Avoid retaining source for ordinary calls.
pub fn needs_integer_source(args: &serde_json::Value) -> bool {
    use serde_json::Value as Json;
    match args {
        Json::Number(n) => n.as_f64().is_some_and(|x| {
            if n.is_f64() {
                x.fract() == 0.0
            } else {
                x.abs() > MAX_SAFE_INTEGER as f64
            }
        }),
        Json::Array(values) => values.iter().any(needs_integer_source),
        Json::Object(fields) => fields.values().any(needs_integer_source),
        _ => false,
    }
}

/// Borrow the exact argument bytes without retaining any credentials.
pub fn argument_source(request: &[u8]) -> Option<&str> {
    let Children::Object(fields) = Children::parse(request)? else {
        return None;
    };
    std::str::from_utf8(fields.get("args")?).ok()
}

/// Borrow each transaction step in the same order as in the request DTO.
pub fn transaction_sources(request: &[u8]) -> Option<Vec<&[u8]>> {
    let Children::Object(fields) = Children::parse(request)? else {
        return None;
    };
    let Children::Array(steps) = Children::parse(fields.get("steps")?)? else {
        return None;
    };
    Some(steps)
}

/// Validate only integer precision. The ordinary argument checker retains
/// responsibility for shape, bounds, and the other scalar types.
pub fn check_integer_args(text: &[u8], schema: Schema, what: &str) -> flower_sdk::Result<()> {
    check(text, schema, 0).map_err(|mut segments| {
        segments.reverse();
        let mut path = String::from("$");
        for part in &segments {
            match part {
                Value::String(key)
                    if !key.is_empty()
                        && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') =>
                {
                    path.push('.');
                    path.push_str(key);
                }
                segment => {
                    path.push('[');
                    path.push_str(&segment.canonical_json().expect("field or index"));
                    path.push(']');
                }
            }
        }
        SchemaError {
            path,
            segments,
            message: "expected an exactly representable integer".into(),
        }
        .invalid_argument(what)
    })
}

fn check(text: &[u8], schema: Schema, depth: usize) -> Result<(), Vec<Value>> {
    if depth > flower_sdk::value::MAX_VALUE_DEPTH {
        return Err(vec![]);
    }
    let first = text.first().copied();
    match schema {
        Schema::Int { .. } if matches!(first, Some(b'-' | b'0'..=b'9')) => {
            let token = std::str::from_utf8(text).map_err(|_| vec![])?;
            let n = token.parse::<f64>().map_err(|_| vec![])?;
            if n.fract() == 0.0 && !exact_integer_token(token, n) {
                return Err(vec![]);
            }
        }
        Schema::Nullable { inner } => return check(text, *inner, depth),
        Schema::Array { .. } | Schema::Tuple { .. } if first == Some(b'[') => {
            let Some(Children::Array(values)) = Children::parse(text) else {
                return Err(vec![]);
            };
            for (index, value) in values.into_iter().enumerate() {
                let item = match schema {
                    Schema::Tuple { elements } => {
                        elements.get(index).copied().unwrap_or(Schema::Json)
                    }
                    Schema::Array { element } => *element,
                    _ => unreachable!(),
                };
                check(value, item, depth + 1).map_err(|mut segments| {
                    segments.push(Value::Number(index as f64));
                    segments
                })?;
            }
        }
        Schema::Object { fields } if first == Some(b'{') => {
            let Some(Children::Object(values)) = Children::parse(text) else {
                return Err(vec![]);
            };
            for field in fields {
                if let Some(value) = values.get(field.name) {
                    check(value, field.schema, depth + 1).map_err(|mut segments| {
                        segments.push(Value::String(field.name.into()));
                        segments
                    })?;
                }
            }
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::request::{MutationRequest, QueryRequest, TransactionRequest, WatchRequest};
    use flower_sdk::schema::v;

    const INT: Schema = v::int().build();
    const NUMBER: Schema = v::number().build();

    #[test]
    fn exact_decimal_inputs_survive_integer_conversion() {
        for input in [
            "0",
            "-0",
            "0e12345",
            "-0.00e-9999",
            "2.00",
            "200e-2",
            "9007199254740992",
            "1267650600228229401496703205376",
        ] {
            check_integer_args(input.as_bytes(), INT, "call").unwrap();
        }
        for input in [
            "1.99999999999999999999",
            "-1.99999999999999999999",
            "1e-999",
            "9007199254740993",
            "9007199254740993.0",
            "1e30",
            "-18446744073709551615",
        ] {
            let number = super::super::parse_json(input.as_bytes()).unwrap();
            assert!(needs_integer_source(&number), "{input}");
            assert!(
                check_integer_args(input.as_bytes(), INT, "call").is_err(),
                "{input}"
            );
            check_integer_args(input.as_bytes(), NUMBER, "call").unwrap();
        }
        for input in ["1", "42", "1.9999999999999998", "-9007199254740991"] {
            assert!(!needs_integer_source(
                &super::super::parse_json(input.as_bytes()).unwrap()
            ));
        }
    }

    #[test]
    fn exactness_follows_schema_and_literal_members_in_all_call_envelopes() {
        const ARGS: Schema = v::object(&[v::field(
            "$serde_json::private::RawValue",
            v::array(&v::tuple(&[NUMBER, v::nullable(&INT)])),
        )]);
        let args = r#"{"$serde_json::private::RawValue":[[1.99999999999999999999,2],[2,1.99999999999999999999]]}"#;
        let input = format!(
            r#"{{"db":"db","module":"m","name":"read","args":{args},"credentials":"private"}}"#
        );
        let query = serde_json::from_str::<QueryRequest>(&input).unwrap();
        let mutation = serde_json::from_str::<MutationRequest>(&input).unwrap();
        let watch = serde_json::from_str::<WatchRequest>(&input).unwrap();
        for parsed in [&query.args, &mutation.call.args, &watch.call.args] {
            assert!(needs_integer_source(parsed));
            assert_eq!(
                parsed["$serde_json::private::RawValue"][1][1].as_f64(),
                Some(2.0)
            );
        }
        assert_eq!(argument_source(input.as_bytes()), Some(args));
        let failure = check_integer_args(args.as_bytes(), ARGS, "call").unwrap_err();
        assert_eq!(failure.code, flower_sdk::error::codes::INVALID_ARGUMENT);
        assert!(
            failure
                .message
                .contains(r#"$["$serde_json::private::RawValue"][1][1]"#)
        );
        let transaction = format!(
            r#"{{"steps":[{{"db":"a","module":"m","method":"one"}},{{"db":"b","module":"m","method":"two","args":{args}}}]}}"#
        );
        let body = serde_json::from_str::<TransactionRequest>(&transaction).unwrap();
        let steps = transaction_sources(transaction.as_bytes()).unwrap();
        assert_eq!(steps.len(), body.steps.len());
        assert_eq!(argument_source(steps[0]), None);
        assert_eq!(argument_source(steps[1]), Some(args));
    }

    #[test]
    fn duplicate_members_use_the_same_last_value_as_the_dto() {
        const SCHEMA: Schema = v::object(&[v::field("k", INT)]);
        let ambiguous = r#"{"k":2,"\u006b":1.99999999999999999999}"#;
        let exact = r#"{"k":1.99999999999999999999,"\u006b":2}"#;
        assert!(check_integer_args(ambiguous.as_bytes(), SCHEMA, "call").is_err());
        assert!(check_integer_args(exact.as_bytes(), SCHEMA, "call").is_ok());
    }
}
