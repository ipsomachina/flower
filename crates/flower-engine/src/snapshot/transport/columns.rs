//! Each batch is a complete, independently readable Parquet file. A
//! homogeneous object batch gets one column per field. Preserve raw JSON
//! tokens for non-integers, and use an opaque value column for heterogeneous
//! collections. No inference is allowed to change a stored byte.

use std::{
    collections::BTreeMap,
    io::{self, Write},
    sync::Arc,
};

use crate::{
    snapshot::write_row,
    storage::codec::{pack_value, unpack_value},
};
use bytes::Bytes;
use parquet::{
    basic::{Compression, Encoding, Repetition, Type as Physical, ZstdLevel},
    column::reader::ColumnReader,
    data_type::{ByteArray, ByteArrayType, Int64Type},
    file::{
        properties::{EnabledStatistics, WriterProperties},
        reader::{FileReader, SerializedFileReader},
        writer::SerializedFileWriter,
    },
    schema::types::{ColumnPath, Type},
};
use serde::Deserialize;
use serde_json::value::RawValue;

use super::invalid;

pub(super) const ROWS: usize = 8192;
pub(super) const BYTES: usize = 2 << 20;
const MAX_FIELDS: usize = 64;
const KEY: &str = "key";
const PACKED: &str = "packed";
type Row = (Vec<u8>, Vec<u8>);

enum Values {
    Bytes(Vec<ByteArray>),
    Integers(Vec<i64>),
}

impl Values {
    // A JSON integer that fits i64 has a unique spelling except for -0.
    // Keep integers unboxed until the first token that needs raw bytes.
    fn push(&mut self, token: &str) {
        if let Self::Integers(numbers) = self {
            if token != "-0"
                && let Ok(n) = token.parse()
            {
                numbers.push(n);
                return;
            }
            let mut raw = Vec::with_capacity(numbers.capacity());
            raw.extend(
                numbers
                    .iter()
                    .map(|n| ByteArray::from(n.to_string().into_bytes())),
            );
            *self = Self::Bytes(raw);
        }
        if let Self::Bytes(raw) = self {
            raw.push(ByteArray::from(token.as_bytes().to_vec()));
        }
    }
}

fn typed(rows: &[Row]) -> Option<Vec<(String, Values)>> {
    let mut columns = Vec::new();
    for (_, packed) in rows {
        let json = unpack_value(packed).ok()?;
        if columns.is_empty() {
            let fields: BTreeMap<String, &RawValue> = serde_json::from_slice(&json).ok()?;
            if fields.is_empty() || fields.len() > MAX_FIELDS {
                return None;
            }
            for field in fields.keys() {
                columns.push((
                    serde_json::to_string(field).ok()?,
                    Values::Integers(Vec::with_capacity(rows.len())),
                ));
            }
        }

        // Match the exact bytes the decoder will emit. Only the values
        // need parsing after the first row. Any difference in field order,
        // spelling, whitespace or LZ4 representation requires packed rows.
        let mut rest = json.strip_prefix(b"{")?;
        for (i, (name, values)) in columns.iter_mut().enumerate() {
            if i != 0 {
                rest = rest.strip_prefix(b",")?;
            }
            rest = rest.strip_prefix(name.as_bytes())?.strip_prefix(b":")?;
            let token = <&RawValue>::deserialize(&mut serde_json::Deserializer::from_slice(rest))
                .ok()?
                .get();
            rest = rest.strip_prefix(token.as_bytes())?;
            values.push(token);
        }
        if rest != b"}" || pack_value(&json) != *packed {
            return None;
        }
    }
    Some(columns)
}

pub(super) fn encode(rows: Vec<Row>) -> io::Result<Vec<u8>> {
    let fields = typed(&rows);
    let mut keys = Vec::with_capacity(rows.len());
    let mut packed = Vec::with_capacity(if fields.is_none() { rows.len() } else { 0 });
    for (key, value) in rows {
        keys.push(ByteArray::from(key));
        if fields.is_none() {
            packed.push(ByteArray::from(value));
        }
    }
    let mut columns = vec![(KEY.to_string(), Values::Bytes(keys))];
    match fields {
        Some(fields) => columns.extend(fields),
        None => columns.push((PACKED.to_string(), Values::Bytes(packed))),
    }
    let mut schema = Vec::new();
    let mut props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::None)
        .set_compression(Compression::ZSTD(
            ZstdLevel::try_new(super::LEVEL).map_err(invalid)?,
        ));
    for (name, values) in &columns {
        let (physical, encoding) = match values {
            Values::Bytes(_) => (Physical::BYTE_ARRAY, Encoding::DELTA_BYTE_ARRAY),
            Values::Integers(_) => (Physical::INT64, Encoding::DELTA_BINARY_PACKED),
        };
        props = props.set_column_encoding(ColumnPath::new(vec![name.clone()]), encoding);
        schema.push(Arc::new(
            Type::primitive_type_builder(name, physical)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .map_err(invalid)?,
        ));
    }
    let schema = Type::group_type_builder("collection")
        .with_fields(schema)
        .build()
        .map_err(invalid)?;
    let mut file = SerializedFileWriter::new(Vec::new(), Arc::new(schema), Arc::new(props.build()))
        .map_err(invalid)?;
    let mut group = file.next_row_group().map_err(invalid)?;
    for (_, values) in columns {
        let mut column = group
            .next_column()
            .map_err(invalid)?
            .ok_or_else(|| invalid("missing Parquet column"))?;
        match values {
            Values::Bytes(values) => column
                .typed::<ByteArrayType>()
                .write_batch(&values, None, None),
            Values::Integers(values) => {
                column.typed::<Int64Type>().write_batch(&values, None, None)
            }
        }
        .map_err(invalid)?;
        column.close().map_err(invalid)?;
    }
    group.close().map_err(invalid)?;
    file.into_inner().map_err(invalid)
}

fn column(reader: ColumnReader, count: usize) -> io::Result<Values> {
    let (read, values) = match reader {
        ColumnReader::ByteArrayColumnReader(mut reader) => {
            let mut values = Vec::with_capacity(count);
            let read = reader
                .read_records(count + 1, None, None, &mut values)
                .map_err(invalid)?;
            (read, Values::Bytes(values))
        }
        ColumnReader::Int64ColumnReader(mut reader) => {
            let mut values = Vec::with_capacity(count);
            let read = reader
                .read_records(count + 1, None, None, &mut values)
                .map_err(invalid)?;
            (read, Values::Integers(values))
        }
        _ => return Err(invalid("unexpected Parquet type")),
    };
    if read != (count, count, count) {
        return Err(invalid("invalid Parquet column length"));
    }
    Ok(values)
}

pub(super) fn decode(bytes: Vec<u8>) -> io::Result<Vec<u8>> {
    let file = SerializedFileReader::new(Bytes::from(bytes)).map_err(invalid)?;
    if file.num_row_groups() != 1 {
        return Err(invalid("expected one Parquet row group"));
    }
    let group = file.get_row_group(0).map_err(invalid)?;
    let meta = group.metadata();
    let count = usize::try_from(meta.num_rows()).map_err(invalid)?;
    if !(1..=ROWS).contains(&count)
        || !(2..=MAX_FIELDS + 1).contains(&group.num_columns())
        || meta.total_byte_size() < 0
        || meta.total_byte_size() > (BYTES * 8) as i64
    {
        return Err(invalid("invalid snapshot row group size"));
    }
    let schema = meta.schema_descr();
    let mut columns = Vec::new();
    for i in 0..group.num_columns() {
        let descriptor = schema.column(i);
        if descriptor.max_def_level() != 0 || descriptor.max_rep_level() != 0 {
            return Err(invalid("unexpected nested Parquet column"));
        }
        let values = column(group.get_column_reader(i).map_err(invalid)?, count)?;
        columns.push((descriptor.name().to_owned(), values));
    }
    let (name, Values::Bytes(keys)) = columns.remove(0) else {
        return Err(invalid("missing record keys"));
    };
    if name != KEY {
        return Err(invalid("unexpected record key column"));
    }
    let mut out = Vec::new();
    if let [(name, Values::Bytes(packed))] = &columns[..]
        && name == PACKED
    {
        for (key, value) in keys.iter().zip(packed) {
            write_row(&mut out, key.data(), value.data())?;
            if out.len() > BYTES {
                return Err(invalid("oversized packed batch"));
            }
        }
        return Ok(out);
    }
    for (name, _) in &columns {
        serde_json::from_str::<String>(name).map_err(invalid)?;
    }
    let mut budget = BYTES;
    let mut json = Vec::new();
    for (i, key) in keys.iter().enumerate() {
        json.clear();
        json.push(b'{');
        for (name, values) in &columns {
            let token_len = match values {
                Values::Bytes(values) => values[i].len(),
                Values::Integers(_) => 0,
            };
            if json.len() + name.len() + token_len > budget {
                return Err(invalid("oversized decoded batch"));
            }
            if json.len() > 1 {
                json.push(b',');
            }
            json.extend_from_slice(name.as_bytes());
            json.push(b':');
            match values {
                Values::Bytes(values) => json.extend_from_slice(values[i].data()),
                Values::Integers(values) => write!(json, "{}", values[i])?,
            }
        }
        json.push(b'}');
        let packed = pack_value(&json);
        budget = budget
            .checked_sub(json.len() + packed.len() + key.len() + 8)
            .ok_or_else(|| invalid("oversized decoded batch"))?;
        write_row(&mut out, key.data(), &packed)?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::basic::Compression;

    fn round_trip(json: &[&[u8]]) -> Vec<u8> {
        let mut logical = Vec::new();
        let rows = json
            .iter()
            .enumerate()
            .map(|(i, value)| {
                let key = i.to_be_bytes().to_vec();
                let packed = pack_value(value);
                write_row(&mut logical, &key, &packed).unwrap();
                (key, packed)
            })
            .collect();
        let encoded = encode(rows).unwrap();
        assert_eq!(decode(encoded.clone()).unwrap(), logical);
        encoded
    }

    #[test]
    fn typed_rows_use_delta_and_zstd_and_keep_exact_json() {
        let encoded = round_trip(&[
            br#"{"at_ms":1000,"data":"a\nb","nested":{"k":true},"sequence":1}"#,
            br#"{"at_ms":1010,"data":"c","nested":null,"sequence":2}"#,
        ]);
        let file = SerializedFileReader::new(Bytes::from(encoded)).unwrap();
        let meta = file.metadata().row_group(0);
        assert_eq!(meta.num_columns(), 5);
        for (i, column) in meta.columns().iter().enumerate() {
            assert!(matches!(column.compression(), Compression::ZSTD(_)));
            let expected = if i == 1 || i == 4 {
                Encoding::DELTA_BINARY_PACKED
            } else {
                Encoding::DELTA_BYTE_ARRAY
            };
            assert!(column.encodings().any(|e| e == expected));
        }
    }

    #[test]
    fn integer_columns_can_switch_to_exact_tokens_late_in_the_batch() {
        let encoded = round_trip(&[
            br#"{"a\"b":-9223372036854775808,"n":1,"v":17}"#,
            br#"{"a\"b":9223372036854775807,"n":2,"v":-15}"#,
            br#"{"a\"b":0,"n":-0,"v":9223372036854775808}"#,
            br#"{"a\"b":1,"n":1.0,"v":{"a":[false,null]}}"#,
        ]);
        let file = SerializedFileReader::new(Bytes::from(encoded)).unwrap();
        let columns = file.metadata().row_group(0).columns();
        assert_eq!(columns.len(), 4);
        assert_eq!(columns[1].column_type(), Physical::INT64);
        assert_eq!(columns[2].column_type(), Physical::BYTE_ARRAY);
        assert_eq!(columns[3].column_type(), Physical::BYTE_ARRAY);
    }

    #[test]
    fn schema_mismatches_use_packed_rows_even_after_a_typed_prefix() {
        for other in [
            br#"{"b":2,"a":1}"#.as_slice(),
            br#"{"a":1,"b":2,"b":2}"#,
            br#"{"a":1,"b": 2}"#,
            br#"{"a":1,"b":2} "#,
            br#"{"a":1,"\u0062":2}"#,
            br#"{"a":1}"#,
            br#"{"a":1,"b":2,"c":3}"#,
        ] {
            let encoded = round_trip(&[br#"{"a":1,"b":2}"#, other]);
            let file = SerializedFileReader::new(Bytes::from(encoded)).unwrap();
            let group = file.metadata().row_group(0);
            assert_eq!(group.num_columns(), 2);
            assert_eq!(group.column(1).column_descr().name(), PACKED);
        }
    }

    #[test]
    fn fallback_preserves_missing_fields_null_scalars_and_spelling() {
        round_trip(&[
            br#"{"n":null}"#,
            br#"{}"#,
            br#"[0]"#,
            br#"false"#,
            br#""hello""#,
        ]);
        round_trip(&[br#"{"b":2,"a":1}"#, br#"{"s":"\u000a"}"#]);
        round_trip(&[br#"{"n":-0}"#, br#"{"n":1.25}"#]);
        assert!(decode(b"not parquet".to_vec()).is_err());
    }
}
