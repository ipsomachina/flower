//! Read-only export of the unversioned checksummed journal.
use super::{FileCommandStore, StoreError, read_entries};
use crate::outbox::CommandStatus;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs::File, path::Path};

/// One original transition, including arguments, failure, receipt and evidence.
/// A numeric argument in this format may have lost its original integer token.
#[derive(Debug, Serialize)]
pub struct LegacyJournalRecord {
    pub request_id: String,
    pub generation: u64,
    pub status: CommandStatus,
    pub numeric_argument_precision_unknown: bool,
    pub record: Box<RawValue>,
}

impl FileCommandStore {
    /// Verify and export every complete entry in append order, under a shared
    /// lock. Leaves a torn final line untouched. Returns no delivery handles.
    pub fn export_legacy(path: impl AsRef<Path>) -> Result<Vec<LegacyJournalRecord>, StoreError> {
        let mut file = File::open(path)?;
        file.lock_shared()?;
        let mut records = Vec::new();
        read_entries(&mut file, |entry| {
            if entry.version.is_some() {
                return Err(StoreError::message(
                    "expected an unversioned legacy command journal",
                ));
            }
            let sorted = SortedJson::parse(entry.record, 0)?;
            let digest = Sha256::digest(serde_json::to_vec(&sorted)?);
            if flower_protocol::hex(&digest) != entry.checksum {
                return Err(StoreError::message("legacy journal checksum mismatch"));
            }

            #[derive(Deserialize)]
            struct Metadata {
                generation: u64,
                status: CommandStatus,
                command: Identity,
            }
            #[derive(Deserialize)]
            struct Identity {
                request_id: String,
            }
            let metadata: Metadata = serde_json::from_str(entry.record.get())?;
            let args = sorted
                .field("command")
                .and_then(|command| command.field("args"))
                .ok_or_else(|| StoreError::message("legacy command has no arguments"))?;
            records.push(LegacyJournalRecord {
                request_id: metadata.command.request_id,
                generation: metadata.generation,
                status: metadata.status,
                numeric_argument_precision_unknown: args.contains_number(),
                record: entry.record.to_owned(),
            });
            Ok(())
        })?;
        Ok(records)
    }
}

// The old writer hashed a recursively key-sorted JSON DOM, then appended the
// same scalars in struct-field order. Keep the writer's exact numeric spelling
// (including unsigned metadata, signed zero and decimal/exponent notation).
// Decode object keys literally, even if a key names a serde_json private token.
#[derive(Serialize)]
#[serde(untagged)]
enum SortedJson<'a> {
    Object(BTreeMap<String, Self>),
    Array(Vec<Self>),
    Scalar(&'a RawValue),
}
// A legacy DOM could never emit duplicate names. Silently overwriting an
// earlier value would let unchecksummed tokens appear in the raw export.
struct UniqueFields;
impl<'de> serde::de::Visitor<'de> for UniqueFields {
    type Value = BTreeMap<String, &'de RawValue>;

    fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        formatter.write_str("a JSON object with unique names")
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut fields = BTreeMap::new();
        while let Some((key, raw)) = map.next_entry()? {
            if fields.insert(key, raw).is_some() {
                return Err(serde::de::Error::custom(
                    "duplicate object name in legacy journal",
                ));
            }
        }
        Ok(fields)
    }
}

impl<'a> SortedJson<'a> {
    fn parse(raw: &'a RawValue, depth: usize) -> Result<Self, StoreError> {
        if depth > 128 {
            return Err(StoreError::message(
                "legacy journal exceeds JSON depth limit",
            ));
        }
        Ok(match raw.get().as_bytes()[0] {
            b'{' => {
                let mut decoder = serde_json::Deserializer::from_str(raw.get());
                let fields = serde::Deserializer::deserialize_map(&mut decoder, UniqueFields)?;
                Self::Object(
                    fields
                        .into_iter()
                        .map(|(key, value)| Ok((key, Self::parse(value, depth + 1)?)))
                        .collect::<Result<_, StoreError>>()?,
                )
            }
            b'[' => {
                let values: Vec<&RawValue> = serde_json::from_str(raw.get())?;
                Self::Array(
                    values
                        .into_iter()
                        .map(|value| Self::parse(value, depth + 1))
                        .collect::<Result<_, _>>()?,
                )
            }
            _ => Self::Scalar(raw),
        })
    }

    fn field(&self, key: &str) -> Option<&Self> {
        match self {
            Self::Object(fields) => fields.get(key),
            _ => None,
        }
    }

    fn contains_number(&self) -> bool {
        match self {
            Self::Object(fields) => fields.values().any(Self::contains_number),
            Self::Array(values) => values.iter().any(Self::contains_number),
            Self::Scalar(raw) => matches!(raw.get().as_bytes()[0], b'-' | b'0'..=b'9'),
        }
    }
}
