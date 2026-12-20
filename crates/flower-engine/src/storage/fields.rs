//! A file-local, per-database dictionary for JSON object keys. IDs are
//! append-only. A read resolves them in the transaction that saw the row.
//! Patches, overlays, moves and backups carry portable values, so members
//! can migrate independently and replay does not depend on allocation order.

use std::borrow::Cow;
use std::collections::{HashMap, hash_map::Entry};

use super::{
    Error, GroupStore, RECORDS, ReadTxn, Result, STORE, STORE_CONTRACT, SnapshotTable, Source,
    WriteTxn, codec,
    keys::{Reader, push_sized},
    pack_value, storage, table_get, table_put, unpack_value,
};
use redb::ReadableTable;

// No valid Flower row has a 4 GiB uncompressed length. Inside the LZ4
// body 0xff cannot occur in UTF-8, even in a JSON string.
const TAG: &[u8] = &[0xff; 4];
const REFERENCE: u8 = 0xff;
const MAX_NAME: usize = 256;
const MAX_FIELDS: u16 = 4096;
const FORMAT: &str = "-fields1";
const PROGRESS: &[u8] = b"fields/progress";
const PAGE_BYTES: usize = 4 << 20;
const PAGE_ROWS: usize = 2048;

fn key(kind: u8, db: &[u8], suffix: &[u8]) -> Result<Vec<u8>> {
    let mut key = Vec::with_capacity(1 + 4 + db.len() + suffix.len());
    key.push(kind);
    push_sized(&mut key, db)?;
    key.extend_from_slice(suffix);
    Ok(key)
}

fn id(value: &[u8]) -> Result<u16> {
    Ok(u16::from_be_bytes(
        value
            .try_into()
            .map_err(|_| Error::corrupt("bad field ID"))?,
    ))
}

fn intern(
    table: &mut redb::Table<'_, &'static [u8], &'static [u8]>,
    db: &[u8],
    name: &[u8],
) -> Result<Option<u16>> {
    let by_name = key(b'N', db, name)?;
    if let Some(value) = table_get(table, &by_name)? {
        return id(&value).map(Some);
    }
    let counter = key(b'C', db, &[])?;
    let next = table_get(table, &counter)?
        .as_deref()
        .map(id)
        .transpose()?
        .unwrap_or(0);
    if next >= MAX_FIELDS {
        return Ok(None);
    }
    let bytes = next.to_be_bytes();
    table_put(table, &key(b'I', db, &bytes)?, name)?;
    table_put(table, &by_name, &bytes)?;
    table_put(table, &counter, &(next + 1).to_be_bytes())?;
    Ok(Some(next))
}

// Find complete quoted tokens followed by a colon, including nested
// objects. Preserve the exact escaped spelling and all other JSON bytes.
fn substitute(json: &[u8], mut field: impl FnMut(&[u8]) -> Result<Option<u16>>) -> Result<Vec<u8>> {
    let mut compact = Vec::new();
    let mut copied = 0;
    let mut i = 0;
    while i < json.len() {
        if json[i] != b'"' {
            i += 1;
            continue;
        }
        let start = i;
        i += 1;
        while i < json.len() {
            let byte = json[i];
            i += 1;
            if byte == b'\\' {
                i += 1;
            } else if byte == b'"' {
                break;
            }
        }
        if json.get(i) == Some(&b':')
            && i - start <= MAX_NAME
            && let Some(number) = field(&json[start..i])?
        {
            compact.extend_from_slice(&json[copied..start]);
            compact.push(REFERENCE);
            compact.extend_from_slice(&number.to_be_bytes());
            copied = i + 1;
        }
    }
    if copied != 0 {
        compact.extend_from_slice(&json[copied..]);
    }
    Ok(compact)
}

impl WriteTxn {
    pub(super) fn pack_record(&self, db: &[u8], json: &[u8]) -> Result<Vec<u8>> {
        if !self.field_ids {
            return Ok(pack_value(json));
        }
        let mut table = self.table(STORE)?;
        let compact = substitute(json, |name| intern(&mut table, db, name))?;
        if compact.is_empty() {
            return Ok(pack_value(json));
        }
        let size = u32::try_from(json.len()).map_err(|_| Error::corrupt("record too large"))?;
        let mut out = TAG.to_vec();
        out.extend_from_slice(&size.to_be_bytes());
        out.extend_from_slice(&pack_value(&compact));
        Ok(out)
    }
}

pub(super) fn size(packed: &[u8]) -> Result<usize> {
    match packed.strip_prefix(TAG) {
        Some(body) => Ok(Reader::new(body).u32()? as usize),
        None => codec::unpacked_size(packed),
    }
}

pub(super) trait Fields {
    fn lookup(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;

    fn unpack_record(&self, db: &[u8], packed: &[u8]) -> Result<Vec<u8>> {
        // One-off reads do not need a cache allocation.
        Decoder {
            fields: self,
            db,
            names: None,
        }
        .unpack(packed)
    }

    fn portable(&self, table: SnapshotTable, key: &[u8], value: &[u8]) -> Result<Option<Vec<u8>>> {
        if table != SnapshotTable::Records || !value.starts_with(TAG) {
            return Ok(None);
        }
        let db = Reader::new(key).sized()?;
        Ok(Some(pack_value(&self.unpack_record(&db, value)?)))
    }
}

/// A dictionary belongs to one database in one transaction. Reuse names
/// across a scan, never across snapshots or a staged write's lifetime.
pub(super) struct Decoder<'a, F: ?Sized> {
    fields: &'a F,
    db: &'a [u8],
    names: Option<HashMap<u16, Vec<u8>>>,
}

impl<'a, F: Fields + ?Sized> Decoder<'a, F> {
    pub(super) fn for_scan(fields: &'a F, db: &'a [u8]) -> Self {
        Self {
            fields,
            db,
            names: Some(HashMap::new()),
        }
    }

    fn name(&mut self, bytes: &[u8]) -> Result<Cow<'_, [u8]>> {
        let lookup = || {
            self.fields
                .lookup(&key(b'I', self.db, bytes)?)?
                .ok_or_else(|| Error::corrupt("unknown field ID"))
        };
        let Some(names) = &mut self.names else {
            return lookup().map(Cow::Owned);
        };
        let name = match names.entry(id(bytes)?) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(lookup()?),
        };
        Ok(Cow::Borrowed(name))
    }

    pub(super) fn portable(
        &mut self,
        table: SnapshotTable,
        value: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        if table != SnapshotTable::Records || !value.starts_with(TAG) {
            return Ok(None);
        }
        Ok(Some(pack_value(&self.unpack(value)?)))
    }

    pub(super) fn unpack(&mut self, packed: &[u8]) -> Result<Vec<u8>> {
        let Some(body) = packed.strip_prefix(TAG) else {
            return unpack_value(packed);
        };
        let expected = size(packed)?;
        let compact = unpack_value(&body[4..])?;
        let mut json = Vec::with_capacity(compact.len());
        let mut rest = compact.as_slice();
        while let Some(at) = rest.iter().position(|byte| *byte == REFERENCE) {
            json.extend_from_slice(&rest[..at]);
            let bytes = rest
                .get(at + 1..at + 3)
                .ok_or_else(|| Error::corrupt("truncated field ID"))?;
            let name = self.name(bytes)?;
            if name.len() > MAX_NAME || json.len().saturating_add(name.len()) >= expected {
                return Err(Error::corrupt("invalid field length"));
            }
            json.extend_from_slice(&name);
            json.push(b':');
            rest = &rest[at + 3..];
        }
        json.extend_from_slice(rest);
        if json.len() != expected {
            return Err(Error::corrupt(
                "record length disagrees with field dictionary",
            ));
        }
        Ok(json)
    }
}

impl Fields for ReadTxn {
    fn lookup(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        match &self.source {
            Source::Snapshot(txn) | Source::Overlay(txn, _) => {
                table_get(&txn.open_table(STORE).map_err(storage)?, key)
            }
            Source::Staged(write) => write.lookup(key),
        }
    }
}

impl Fields for WriteTxn {
    fn lookup(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        table_get(&self.table(STORE)?, key)
    }
}

pub(super) fn matches_contract(stored: &str, contract: &str) -> bool {
    stored.strip_suffix(FORMAT) == Some(contract)
}

impl GroupStore {
    pub(super) fn fields_on_disk(&self) -> Result<bool> {
        use redb::ReadableDatabase;
        let txn = self.db.begin_read().map_err(storage)?;
        Ok(
            table_get(&txn.open_table(STORE).map_err(storage)?, STORE_CONTRACT)?
                .is_some_and(|bytes| bytes.ends_with(FORMAT.as_bytes())),
        )
    }

    /// Upgrade or downgrade a claimed, offline group file before serving.
    /// The cursor and rewritten rows commit together. Keep the new format
    /// fence throughout either direction, until every legacy row is back.
    pub fn migrate_record_fields(&mut self, contract: &str, enable: bool) -> Result<()> {
        while !self.rewrite_page(contract, enable)? {}
        self.field_ids = enable;
        Ok(())
    }

    fn rewrite_page(&self, contract: &str, enable: bool) -> Result<bool> {
        let mut write = self.begin_write()?;
        write.field_ids = enable;
        let tagged = format!("{contract}{FORMAT}");
        let mut cursor = Vec::new();
        {
            let mut store = write.table(STORE)?;
            let current = table_get(&store, STORE_CONTRACT)?
                .ok_or_else(|| Error::corrupt("unclaimed group file"))?;
            let previous = table_get(&store, PROGRESS)?;
            let compact = current == tagged.as_bytes();
            if !compact && current != contract.as_bytes() {
                return Err(Error::corrupt("incompatible group file"));
            }
            if previous.is_none() && compact == enable {
                return Ok(true);
            }
            if let Some((direction, after)) = previous.as_deref().and_then(|row| row.split_first())
                && *direction == u8::from(enable)
            {
                cursor.extend_from_slice(after);
                cursor.push(0);
            }
            table_put(&mut store, STORE_CONTRACT, tagged.as_bytes())?;
        }
        let mut rows = Vec::new();
        let mut used = 0;
        {
            let table = write.table(RECORDS)?;
            for item in table.range(cursor.as_slice()..).map_err(storage)? {
                let (key, value) = item.map_err(storage)?;
                used += key.value().len() + value.value().len();
                rows.push((key.value().to_vec(), value.value().to_vec()));
                if rows.len() >= PAGE_ROWS || used >= PAGE_BYTES {
                    break;
                }
            }
        }
        let done = rows.is_empty();
        if let Some((last, _)) = rows.last() {
            let mut progress = vec![u8::from(enable)];
            progress.extend_from_slice(last);
            table_put(&mut write.table(STORE)?, PROGRESS, &progress)?;
            let mut records = write.table(RECORDS)?;
            for (key, value) in rows {
                if enable == value.starts_with(TAG) {
                    continue;
                }
                let db = Reader::new(&key).sized()?;
                let json = write.unpack_record(&db, &value)?;
                let packed = write.pack_record(&db, &json)?;
                if packed != value {
                    table_put(&mut records, &key, &packed)?;
                }
            }
        } else {
            let mut store = write.table(STORE)?;
            store.remove(PROGRESS).map_err(storage)?;
            if !enable {
                table_put(&mut store, STORE_CONTRACT, contract.as_bytes())?;
            }
        }
        write.commit()?;
        Ok(done)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::keys::encode_record_key;
    const ROW: &[u8] = br#"{"long_field_name":{"escaped\"field":null},"also_long_field_name":[{"long_field_name":17}],"note":"a \"quoted\": value"}"#;

    #[test]
    fn scans_resolve_each_field_once_per_database_and_read() {
        struct Count(std::cell::Cell<usize>);
        impl Fields for Count {
            fn lookup(&self, encoded: &[u8]) -> Result<Option<Vec<u8>>> {
                self.0.set(self.0.get() + 1);
                Ok(Some(if encoded == key(b'I', b"a", &[0, 1])? {
                    br#""a""#.to_vec()
                } else {
                    br#""b""#.to_vec()
                }))
            }
        }
        let fields = Count(std::cell::Cell::new(0));
        let mut packed = TAG.to_vec();
        packed.extend_from_slice(&7u32.to_be_bytes());
        packed.extend_from_slice(&pack_value(&[b'{', REFERENCE, 0, 1, b'1', b'}']));
        for (db, expected) in [(b"a", br#"{"a":1}"#), (b"b", br#"{"b":1}"#)] {
            let mut decoder = Decoder::for_scan(&fields, db);
            for _ in 0..100 {
                assert_eq!(decoder.unpack(&packed).unwrap(), expected);
            }
        }
        assert_eq!(fields.0.get(), 2);
    }

    #[test]
    fn migration_resumes_without_changing_logical_rows_or_revisions() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("group.redb");
        let mut store = GroupStore::create(&path).unwrap();
        store.claim_contract("demo").unwrap().unwrap();
        let write = store.begin_write().unwrap();
        for n in 0..PAGE_ROWS + 5 {
            write.put_record(b"a", 1, &n.to_be_bytes(), ROW).unwrap();
        }
        write
            .put_record(b"b", 1, b"x", br#"{"other_field":1}"#)
            .unwrap();
        write
            .set_meta_u64(b"a", super::super::meta::REVISION, 73)
            .unwrap();
        write.commit().unwrap();
        let portable = crate::snapshot::encode_snapshot(&store, b"a").unwrap();
        assert!(!store.rewrite_page("demo", true).unwrap());
        drop(store);
        store = GroupStore::open(&path).unwrap();
        assert!(store.claim_contract("other").unwrap().is_err());
        store.migrate_record_fields("demo", true).unwrap();
        let write = store.begin_write().unwrap();
        let first = encode_record_key(b"a", 1, &0usize.to_be_bytes()).unwrap();
        let packed = table_get(&write.table(RECORDS).unwrap(), &first)
            .unwrap()
            .unwrap();
        assert!(packed.starts_with(TAG));
        assert!(packed.len() < pack_value(ROW).len());
        assert_eq!(
            write
                .lookup(&key(b'I', b"a", &[0, 0]).unwrap())
                .unwrap()
                .unwrap(),
            br#""long_field_name""#
        );
        assert_eq!(
            write
                .lookup(&key(b'I', b"b", &[0, 0]).unwrap())
                .unwrap()
                .unwrap(),
            br#""other_field""#
        );
        assert_eq!(
            write
                .scan_records(b"a", 1, None, None, None, false)
                .unwrap()
                .len(),
            PAGE_ROWS + 5
        );
        drop(write);
        let read = store.begin_read().unwrap();
        assert_eq!(
            read.meta_u64(b"a", super::super::meta::REVISION).unwrap(),
            73
        );
        assert_eq!(
            read.get_record(b"a", 1, &0usize.to_be_bytes())
                .unwrap()
                .unwrap(),
            ROW
        );
        assert_eq!(
            crate::snapshot::encode_snapshot(&store, b"a").unwrap(),
            portable
        );
        drop(read);
        store.migrate_record_fields("demo", false).unwrap();
        let write = store.begin_write().unwrap();
        assert_eq!(
            table_get(&write.table(RECORDS).unwrap(), &first)
                .unwrap()
                .unwrap(),
            pack_value(ROW)
        );
        assert_eq!(write.lookup(STORE_CONTRACT).unwrap().unwrap(), b"demo");
    }

    #[test]
    fn overlays_and_aborted_writes_never_expose_uncommitted_ids() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = GroupStore::create(dir.path().join("group.redb")).unwrap();
        store.claim_contract("demo").unwrap().unwrap();
        store.migrate_record_fields("demo", true).unwrap();
        let staged = store.begin_scratch().unwrap();
        staged.log_writes();
        staged.write().put_record(b"db", 1, b"k", ROW).unwrap();
        let mut overlay = super::super::Overlay::default();
        staged.extend_overlay(&mut overlay, 0).unwrap();
        drop(staged);
        let read = store
            .begin_overlay(std::sync::Arc::new(overlay), None)
            .unwrap();
        assert_eq!(read.get_record(b"db", 1, b"k").unwrap().unwrap(), ROW);
        assert!(
            read.lookup(&key(b'C', b"db", &[]).unwrap())
                .unwrap()
                .is_none()
        );
    }
}
