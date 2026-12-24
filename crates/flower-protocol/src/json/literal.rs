//! Decode field names literally, even if a dependency enables serde_json's
//! raw_value or arbitrary_precision feature. The default Value deserializer
//! interprets some leading fields as serialization markers.
use flower_sdk::value::MAX_VALUE_DEPTH;
use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Number, Value as Json};
use std::fmt;
use std::marker::PhantomData;

use super::Value;

/// Decode stored bytes directly into the guest model.
pub fn parse_value(bytes: &[u8]) -> serde_json::Result<Value> {
    parse(bytes, MAX_VALUE_DEPTH)
}

/// Read a storage record whose fields are individually bounded guest
/// values. The enclosing record is not passed to the guest.
pub fn parse_value_object(
    bytes: &[u8],
) -> serde_json::Result<std::collections::BTreeMap<String, Value>> {
    match parse(bytes, MAX_VALUE_DEPTH + 1)? {
        Value::Object(fields) => Ok(fields),
        _ => Err(de::Error::custom("expected a JSON object")),
    }
}

/// Deserialize a record whose fields are individually bounded values.
pub fn literal_object<'de, D: Deserializer<'de>>(input: D) -> Result<Json, D::Error> {
    input.deserialize_map(Read(MAX_VALUE_DEPTH + 1, PhantomData))
}

/// Decode a single JSON value, preserving full-width integer counters.
pub fn parse_json(bytes: &[u8]) -> serde_json::Result<Json> {
    parse(bytes, MAX_VALUE_DEPTH)
}

/// Decode a protocol envelope. Allow space for the outer event, patch
/// array and operation object. Individual guest values still have their
/// own depth bound when decoded as application data.
pub fn parse_wire_json(bytes: &[u8]) -> serde_json::Result<Json> {
    parse(bytes, MAX_VALUE_DEPTH + 3)
}

fn parse<T: Target>(bytes: &[u8], limit: usize) -> serde_json::Result<T> {
    let mut input = serde_json::Deserializer::from_slice(bytes);
    // serde_json rejects the 128th container. The guest accepts a value
    // with 128 enclosing containers. Read checks that bound on every child.
    input.disable_recursion_limit();
    let value = input.deserialize_any(Read(limit, PhantomData))?;
    input.end()?;
    Ok(value)
}

pub(crate) struct Literal<T>(pub T);

// Share the visitor without allocating an intermediate JSON tree for every
// record read or converting protocol counters to guest f64s.
trait Target: From<()> + From<bool> + From<String> + From<Vec<Self>> {
    type Object: Default + Extend<(String, Self)> + Into<Self>;
    fn number(n: Number) -> Option<Self>;
}

impl Target for Value {
    type Object = std::collections::BTreeMap<String, Value>;

    fn number(n: Number) -> Option<Self> {
        n.as_f64().filter(|n| n.is_finite()).map(Value::Number)
    }
}

impl Target for Json {
    type Object = serde_json::Map<String, Json>;

    fn number(n: Number) -> Option<Self> {
        Some(Json::Number(n))
    }
}

impl<'de, T: Target> Deserialize<'de> for Literal<T> {
    fn deserialize<D: Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        input
            .deserialize_any(Read(MAX_VALUE_DEPTH, PhantomData))
            .map(Literal)
    }
}

struct Read<T>(usize, PhantomData<T>);

// With arbitrary_precision, serde_json delivers some numbers through a
// synthetic one-entry MapAccess. Ask for an optional key: JSON object keys
// are always present (visit_some), whereas the synthetic key is a bare
// string. Matching the spelling alone would corrupt genuine object fields.
enum Key {
    Field(String),
    Number,
}

impl<'de> Deserialize<'de> for Key {
    fn deserialize<D: Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        struct ReadKey;
        impl<'de> Visitor<'de> for ReadKey {
            type Value = Key;

            fn expecting(&self, out: &mut fmt::Formatter) -> fmt::Result {
                out.write_str("a JSON object key")
            }

            fn visit_some<D: Deserializer<'de>>(self, input: D) -> Result<Key, D::Error> {
                String::deserialize(input).map(Key::Field)
            }

            fn visit_str<E>(self, key: &str) -> Result<Key, E> {
                Ok(match key {
                    "$serde_json::private::Number" => Key::Number,
                    other => Key::Field(other.to_owned()),
                })
            }
        }
        input.deserialize_option(ReadKey)
    }
}

// Charge a level only when the container actually has a child.
impl<'de, T: Target> de::DeserializeSeed<'de> for &Read<T> {
    type Value = T;

    fn deserialize<D: Deserializer<'de>>(self, input: D) -> Result<T, D::Error> {
        let remaining = self
            .0
            .checked_sub(1)
            .ok_or_else(|| de::Error::custom("JSON exceeds depth bound"))?;
        input.deserialize_any(Read(remaining, PhantomData))
    }
}

impl<'de, T: Target> Visitor<'de> for Read<T> {
    type Value = T;

    fn expecting(&self, out: &mut fmt::Formatter) -> fmt::Result {
        out.write_str("a JSON value")
    }

    fn visit_unit<E>(self) -> Result<T, E> {
        Ok(().into())
    }

    fn visit_bool<E>(self, flag: bool) -> Result<T, E> {
        Ok(flag.into())
    }

    fn visit_i64<E: de::Error>(self, n: i64) -> Result<T, E> {
        T::number(n.into()).ok_or_else(|| E::custom("invalid JSON integer"))
    }

    fn visit_u64<E: de::Error>(self, n: u64) -> Result<T, E> {
        T::number(n.into()).ok_or_else(|| E::custom("invalid JSON integer"))
    }

    // An existing serde_json::Value can expose larger integers directly.
    // Match the f64 representation used when reading them from JSON text.
    fn visit_i128<E: de::Error>(self, n: i128) -> Result<T, E> {
        self.visit_f64(n as f64)
    }

    fn visit_u128<E: de::Error>(self, n: u128) -> Result<T, E> {
        self.visit_f64(n as f64)
    }

    fn visit_f64<E: de::Error>(self, n: f64) -> Result<T, E> {
        Number::from_f64(n)
            .and_then(T::number)
            .ok_or_else(|| E::custom("nonfinite JSON number"))
    }

    fn visit_str<E>(self, text: &str) -> Result<T, E> {
        Ok(text.to_owned().into())
    }

    fn visit_string<E>(self, text: String) -> Result<T, E> {
        Ok(text.into())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<T, A::Error> {
        let mut values = Vec::new();
        while let Some(value) = items.next_element_seed(&self)? {
            values.push(value);
        }
        Ok(values.into())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut fields: A) -> Result<T, A::Error> {
        let mut values = T::Object::default();
        while let Some(key) = fields.next_key::<Key>()? {
            let Key::Field(key) = key else {
                let token: String = fields.next_value()?;
                // Use the ordinary float parser for decimals, -0, and
                // integers outside the i64/u64 range in both builds.
                return self.visit_f64(serde_json::from_str(&token).map_err(de::Error::custom)?);
            };
            let value = fields.next_value_seed(&self)?;
            values.extend([(key, value)]);
        }
        Ok(values.into())
    }
}
