//! Server-bound, opt-in SQL pages over a declared counted order.
use crate::{descriptors::IndexDescriptor, error::Error};
use flower_sdk::{Value, schema::Schema};

/// The origin of a failed pageable invocation, retained before the guest ABI
/// returns its code and optional typed details to the caller.
#[derive(Debug)]
pub enum SqlPageError {
    Host(flower_sdk::Failure),
    Application(flower_sdk::Failure),
}

impl From<flower_sdk::Failure> for SqlPageError {
    fn from(failure: flower_sdk::Failure) -> Self {
        Self::Host(failure)
    }
}

/// Query input after the transport has authenticated and decoded any cursor.
#[derive(Clone, Debug)]
pub struct SqlPageRequest {
    pub size: u32,
    pub position: SqlPagePosition,
    pub expected_binding: Option<[u8; 32]>,
}

/// Numbered pages are one-based. Keyset positions are exclusive.
#[derive(Clone, Debug)]
pub enum SqlPagePosition {
    Numbered(u64),
    After {
        key: Option<Vec<u8>>,
        remaining: Option<u64>,
    },
}

/// A complete result from one pinned read. Transport protects the private fields.
#[derive(Clone, Debug)]
pub struct SqlPage {
    pub rows: Vec<Value>,
    pub total: Option<u64>,
    pub next_key: Option<Vec<u8>>,
    pub remaining: Option<u64>,
    pub effective_page: Option<u64>,
    pub binding: [u8; 32],
    pub examined: u32,
    pub exact_numbered: bool,
    pub nodes_read: u64,
    pub node_bytes_read: u64,
}

pub(crate) const INTERNAL: &str = "$flower.sql.rank.v1/";
pub(crate) const MARKER: &[u8] = b"\xffSQLrank1";
pub(crate) const INVALID_SORT: &[u8] = &[255];
pub(crate) const KEY_BYTES: usize = 512;
pub(crate) const PARTITION_BYTES: usize = 1024;
// Canonical JSON can encode one source byte using a six-byte escape.
pub(crate) const PRIMARY_BYTES: usize = 6 * KEY_BYTES + 2;

/// Generate an independent interned ID. The staging diff treats a change in
/// the encoding descriptor as an incompatible index change requiring a new name.
pub(crate) fn companion(
    name: &str,
    fields: &[String],
    key: Schema,
    row: Schema,
) -> Result<IndexDescriptor, &'static str> {
    if !matches!(key, Schema::String { .. }) {
        return Err("ranked indexes require a String primary key");
    }
    let Schema::Object { fields: schema } = row else {
        return Err("ranked indexes require an object collection");
    };
    if fields.is_empty() || fields.len() > 8 {
        return Err("ranked indexes accept one to eight fields");
    }
    let mut tag = "";
    for (i, field) in fields.iter().enumerate() {
        if fields[..i].contains(field) {
            return Err("duplicate ranked field");
        }
        let mut ty = schema
            .iter()
            .find(|f| f.name == field)
            .ok_or("unknown ranked field")?
            .schema;
        if let Schema::Nullable { inner } = ty {
            ty = *inner;
        }
        if i + 1 == fields.len() {
            tag = match ty {
                Schema::Int { .. } | Schema::Number { .. } => "number",
                Schema::DecimalI64 => "i64",
                Schema::DecimalU64 => "u64",
                Schema::String { .. } | Schema::Enum { .. } => "string",
                Schema::Boolean => "bool",
                _ => return Err("unsupported ranked sort type"),
            };
        } else if !matches!(ty, Schema::String { .. } | Schema::Enum { .. }) {
            return Err("ranked equality partitions require String fields");
        }
    }
    let mut spec = vec![format!("{INTERNAL}{tag}")];
    spec.extend_from_slice(fields);
    Ok(IndexDescriptor {
        name: format!("{INTERNAL}{name}"),
        fields: spec,
    })
}

/// Preserve SQL NULL/missing sort semantics. A NULL/missing partition cannot
/// satisfy ordinary equality. A staging tracks historical rows it cannot
/// encode, so the reader refuses the incomplete order until they are repaired.
pub(crate) fn index_parts<E: From<Error>>(
    row: &Value,
    tag: &str,
    fields: &[String],
    mut encode: impl FnMut(&Value) -> Result<Vec<u8>, E>,
) -> Result<Option<Vec<Vec<u8>>>, E> {
    let invalid = || Some(vec![MARKER.to_vec(), INVALID_SORT.to_vec()]);
    let Value::Object(map) = row else {
        return Ok(invalid());
    };
    let (sort, partition) = fields
        .split_last()
        .ok_or_else(|| Error::corrupt("empty ranked fields"))?;
    let mut components = vec![MARKER.to_vec()];
    let mut n = 0;
    for field in partition {
        let Some(Value::String(_)) = map.get(field) else {
            return Ok(None);
        };
        if matches!(&map[field],Value::String(s) if s.len()>PARTITION_BYTES) {
            return Ok(invalid());
        }
        let raw = encode(&map[field])?;
        n += 4 + raw.len();
        if n > PARTITION_BYTES {
            return Ok(invalid());
        }
        components.push(raw);
    }
    let val = map.get(sort).unwrap_or(&Value::Null);
    // Charge callers that meter raw index component bytes.
    let sort = match ordered(val, tag) {
        Ok(sort) => sort,
        Err(Error::Manifest(_)) => return Ok(invalid()),
        Err(error) => return Err(error.into()),
    };
    let _ = encode(val)?;
    components.push(sort);
    Ok(Some(components))
}

// A zero byte in the source becomes 00 ff; 00 00 terminates. A string
// precedes every strict extension and UTF-8 comparison stays bytewise.
fn escaped(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), Error> {
    for &b in bytes {
        out.push(b);
        if b == 0 {
            out.push(255);
        }
        if out.len() + 2 > KEY_BYTES {
            return Err(Error::Manifest("ranked key exceeds 512 bytes".into()));
        }
    }
    out.extend_from_slice(&[0, 0]);
    Ok(())
}

pub(crate) fn ordered(val: &Value, tag: &str) -> Result<Vec<u8>, Error> {
    if *val == Value::Null {
        return Ok(vec![0]);
    }
    let mut out = vec![1];
    let bad = || Error::Manifest("ranked value cannot be ordered under its deployed schema".into());
    match (val, tag) {
        (Value::Number(x), "number") if x.is_finite() => {
            let bits = if *x == 0.0 { 0 } else { x.to_bits() };
            let ord = if bits >> 63 == 0 {
                bits ^ (1 << 63)
            } else {
                !bits
            };
            out.extend_from_slice(&ord.to_be_bytes());
        }
        (Value::String(s), "string") => escaped(&mut out, s.as_bytes())?,
        (Value::String(s), "i64") => out.extend_from_slice(
            &((s.parse::<i64>().map_err(|_| bad())? as u64) ^ (1 << 63)).to_be_bytes(),
        ),
        (Value::String(s), "u64") => {
            out.extend_from_slice(&s.parse::<u64>().map_err(|_| bad())?.to_be_bytes())
        }
        (Value::Bool(b), "bool") => out.push(u8::from(*b)),
        _ => return Err(bad()),
    }
    Ok(out)
}

pub(crate) fn total_key(sort: &[u8], primary: &[u8]) -> Result<Vec<u8>, Error> {
    if sort == INVALID_SORT {
        return Err(Error::Manifest(
            "row exceeds its ranked index contract".into(),
        ));
    }
    if primary.len() > PRIMARY_BYTES {
        return Err(Error::Manifest(
            "ranked primary key exceeds its limit".into(),
        ));
    }
    let Value::String(id) = crate::json::parse_value(primary)? else {
        return Err(Error::Manifest("ranked primary key is not a string".into()));
    };
    let mut key = sort.to_vec();
    escaped(&mut key, id.as_bytes())?;
    if key.len() > KEY_BYTES {
        return Err(Error::Manifest("ranked key exceeds 512 bytes".into()));
    }
    Ok(key)
}
