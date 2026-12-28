//! Read-only export of the unversioned checksummed journal.
use super::{FileCommandStore, StoreError, read_entries};
use crate::outbox::CommandStatus;
use serde::Serialize;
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
    pub record: LegacyRecordJson,
}

impl FileCommandStore {
    /// Verify and export every complete entry in append order, under a shared
    /// lock. Leaves a torn final line untouched. Returns no delivery handles.
    pub fn export_legacy(path: impl AsRef<Path>) -> Result<Vec<LegacyJournalRecord>, StoreError> {
        let mut file = File::open(path)?;
        file.lock_shared()?;
        let mut records = Vec::new();
        read_entries(&mut file, |line| {
            let text = std::str::from_utf8(line).map_err(StoreError::new)?;
            let envelope = Json::parse(text)?;
            let Kind::Object(fields) = &envelope.kind else {
                return Err(StoreError::message("invalid legacy envelope"));
            };
            if fields.contains_key("version") {
                return Err(StoreError::message(
                    "expected an unversioned legacy command journal",
                ));
            }
            if fields.len() != 2 {
                return Err(StoreError::message("invalid legacy envelope"));
            }
            let record = envelope.field("record")?;
            let checksum: String = serde_json::from_str(envelope.field("checksum")?.raw)?;
            let digest = Sha256::digest(serde_json::to_vec(record)?);
            if flower_protocol::hex(&digest) != checksum {
                return Err(StoreError::message("legacy journal checksum mismatch"));
            }

            let command = record.field("command")?;
            records.push(LegacyJournalRecord {
                request_id: serde_json::from_str(command.field("request_id")?.raw)?,
                generation: serde_json::from_str(record.field("generation")?.raw)?,
                status: serde_json::from_str(record.field("status")?.raw)?,
                numeric_argument_precision_unknown: command.field("args")?.contains_number(),
                record: LegacyRecordJson(record.raw.into()),
            });
            Ok(())
        })?;
        Ok(records)
    }
}

/// A verified legacy record. A historical object can start with a literal
/// "$serde_json::private::RawValue" key, which RawValue now rejects.
#[derive(Debug)]
pub struct LegacyRecordJson(Box<str>);
impl LegacyRecordJson {
    /// Original JSON bytes, including member order and exact numeric tokens.
    pub fn get(&self) -> &str {
        &self.0
    }
}
impl Serialize for LegacyRecordJson {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        Json::parse(self.get())
            .map_err(serde::ser::Error::custom)?
            .serialize(serializer)
    }
}

// serde_json parses each scalar without changing its spelling.
// Traverse the containers here to retain original spans and detect duplicate
// keys. The old writer hashed this tree with recursively sorted object keys.
#[derive(Serialize)]
#[serde(transparent)]
struct Json<'a> {
    #[serde(skip)]
    raw: &'a str,
    kind: Kind<'a>,
}
#[derive(Serialize)]
#[serde(untagged)]
enum Kind<'a> {
    Object(BTreeMap<String, Json<'a>>),
    Array(Vec<Json<'a>>),
    Scalar(&'a RawValue),
}
impl<'a> Json<'a> {
    fn parse(text: &'a str) -> Result<Self, StoreError> {
        let mut reader = Reader(text);
        let value = reader.value(0)?;
        if !reader.trim().is_empty() {
            return Err(StoreError::message("trailing legacy journal data"));
        }
        Ok(value)
    }

    fn field(&self, key: &str) -> Result<&Self, StoreError> {
        if let Kind::Object(fields) = &self.kind
            && let Some(field) = fields.get(key)
        {
            return Ok(field);
        }
        Err(StoreError::message(format!("missing legacy field {key}")))
    }

    fn contains_number(&self) -> bool {
        match &self.kind {
            Kind::Object(fields) => fields.values().any(Self::contains_number),
            Kind::Array(values) => values.iter().any(Self::contains_number),
            Kind::Scalar(raw) => matches!(raw.get().as_bytes()[0], b'-' | b'0'..=b'9'),
        }
    }
}

struct Reader<'a>(&'a str);
impl<'a> Reader<'a> {
    fn trim(&mut self) -> &'a str {
        self.0 = self.0.trim_start_matches([' ', '\r', '\n', '\t']);
        self.0
    }

    fn take(&mut self, token: char) -> bool {
        if let Some(tail) = self.trim().strip_prefix(token) {
            self.0 = tail;
            true
        } else {
            false
        }
    }

    fn scalar<T: serde::Deserialize<'a>>(&mut self) -> Result<T, StoreError> {
        let mut tokens = serde_json::Deserializer::from_str(self.0).into_iter::<T>();
        let token = tokens
            .next()
            .ok_or_else(|| StoreError::message("missing JSON token"))??;
        self.0 = &self.0[tokens.byte_offset()..];
        Ok(token)
    }

    fn value(&mut self, depth: usize) -> Result<Json<'a>, StoreError> {
        if depth > 129 {
            return Err(StoreError::message(
                "legacy journal exceeds JSON depth limit",
            ));
        }
        let start = self.trim();
        let kind = if self.take('{') {
            let mut fields = BTreeMap::new();
            if !self.take('}') {
                loop {
                    let key = self.scalar::<String>()?;
                    if !self.take(':') {
                        return Err(StoreError::message("expected colon in legacy object"));
                    }
                    if fields.insert(key, self.value(depth + 1)?).is_some() {
                        return Err(StoreError::message(
                            "duplicate object name in legacy journal",
                        ));
                    }
                    if !self.take(',') {
                        break;
                    }
                }
                if !self.take('}') {
                    return Err(StoreError::message("invalid legacy object"));
                }
            }
            Kind::Object(fields)
        } else if self.take('[') {
            let mut values = Vec::new();
            if !self.take(']') {
                loop {
                    values.push(self.value(depth + 1)?);
                    if !self.take(',') {
                        break;
                    }
                }
                if !self.take(']') {
                    return Err(StoreError::message("invalid legacy array"));
                }
            }
            Kind::Array(values)
        } else {
            let token = self.scalar::<&RawValue>()?;
            if token.get().starts_with('"') {
                serde_json::from_str::<String>(token.get())?;
            }
            Kind::Scalar(token)
        };
        Ok(Json {
            raw: &start[..start.len() - self.0.len()],
            kind,
        })
    }
}
