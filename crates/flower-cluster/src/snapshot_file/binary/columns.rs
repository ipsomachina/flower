//! Each batch is a complete, independently readable Parquet file. A
//! homogeneous object batch gets one column per field. Preserve raw JSON
//! tokens for non-integers, and use an opaque value column for heterogeneous
//! collections. No inference is allowed to change a stored byte.

use std::{collections::BTreeMap, io, sync::Arc};

use bytes::Bytes;
use flower_engine::{
    snapshot::write_row,
    storage::codec::{pack_value, unpack_value},
};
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

fn integer(token: &str) -> Option<i64> {
    let n: i64 = token.parse().ok()?;
    (n.to_string() == token).then_some(n)
}

fn typed(rows: &[Row]) -> Option<Vec<(String, Values)>> {
    let mut names: Vec<String> = Vec::new();
    let mut columns: Vec<Vec<ByteArray>> = Vec::new();
    for (_, packed) in rows {
        let json = unpack_value(packed).ok()?;
        let fields: BTreeMap<String, &RawValue> = serde_json::from_slice(&json).ok()?;
        if fields.is_empty() || fields.len() > MAX_FIELDS {
            return None;
        }
        if names.is_empty() {
            names = fields
                .keys()
                .map(serde_json::to_string)
                .collect::<Result<_, _>>()
                .ok()?;
            columns.resize_with(names.len(), || Vec::with_capacity(rows.len()));
        }
        if fields.len() != names.len() {
            return None;
        }
        let mut exact = vec![b'{'];
        for (i, (field, token)) in fields.iter().enumerate() {
            if serde_json::to_string(field).ok()? != names[i] {
                return None;
            }
            append(&mut exact, &names[i], token.get().as_bytes());
            columns[i].push(ByteArray::from(token.get().as_bytes().to_vec()));
        }
        exact.push(b'}');
        if exact != json || pack_value(&exact) != *packed {
            return None;
        }
    }
    Some(
        names
            .into_iter()
            .zip(columns)
            .map(|(name, values)| {
                let numbers: Option<Vec<_>> = values
                    .iter()
                    .map(|value| integer(value.as_utf8().ok()?))
                    .collect();
                (
                    name,
                    numbers
                        .map(Values::Integers)
                        .unwrap_or(Values::Bytes(values)),
                )
            })
            .collect(),
    )
}

fn append(json: &mut Vec<u8>, name: &str, token: &[u8]) {
    if json.len() > 1 {
        json.push(b',');
    }
    json.extend_from_slice(name.as_bytes());
    json.push(b':');
    json.extend_from_slice(token);
}

pub(super) fn encode(rows: Vec<Row>) -> io::Result<Vec<u8>> {
    let fields = typed(&rows);
    let (keys, packed): (Vec<_>, Vec<_>) = rows
        .into_iter()
        .map(|(key, value)| (ByteArray::from(key), ByteArray::from(value)))
        .unzip();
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
    for (i, key) in keys.iter().enumerate() {
        let mut json = vec![b'{'];
        for (name, values) in &columns {
            let token_len = match values {
                Values::Bytes(values) => values[i].len(),
                Values::Integers(_) => 0,
            };
            if json.len() + name.len() + token_len > budget {
                return Err(invalid("oversized decoded batch"));
            }
            match values {
                Values::Bytes(values) => append(&mut json, name, values[i].data()),
                Values::Integers(values) => {
                    append(&mut json, name, values[i].to_string().as_bytes())
                }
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
