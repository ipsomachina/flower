//! A file-local, per-database dictionary for JSON object keys. IDs are
//! append-only. A read resolves them in the transaction that saw the row.
//! Patches, overlays, moves and backups carry portable values, so members
//! can migrate independently and replay does not depend on allocation order.

use std::borrow::Cow;

use super::{
    Error, GroupStore, RECORDS, ReadTxn, Result, STORE, STORE_CONTRACT, SnapshotTable, Source,
    WriteTxn, codec,
    keys::{Reader, push_sized},
    pack_value, storage, table_get, table_put, unpack_value,
};
use redb::ReadableTable;

// A zero-length v7 block cannot emit a literal. Escaped stamps always
// have the high bit set. Fixed-width stamps start with four 0xff bytes.
pub(super) const TAG: &[u8] = &[0, 0, 0, 0, 0x10];

const REFERENCE: u8 = 0xff;
const MAX_NAME: usize = 256;
const MAX_FIELDS: u16 = 4096;
const FORMAT: &str = "-fields1";
const PROGRESS: &[u8] = b"fields/progress";
const PAGE_BYTES: usize = 4 << 20;
const PAGE_ROWS: usize = 2048;

pub(super) fn is_interned(bytes: &[u8]) -> bool {
    bytes.starts_with(TAG)
}

pub(super) fn revision(packed: &[u8]) -> Result<u64> {
    if is_interned(packed) {
        Ok(0)
    } else {
        Ok(codec::record_frame(packed)?.revision)
    }
}

// Stamps and normalized maximum-length blocks must survive local compression,
// replication and migrations byte for byte.
pub(super) fn can_intern(packed: &[u8]) -> Result<bool> {
    Ok(!codec::could_be_v7_max(packed)
        && codec::record_frame(packed)?.revision == 0
        && codec::original_v7_parts(packed).is_none())
}

fn plain(json: &[u8]) -> Result<Vec<u8>> {
    let size = u32::try_from(json.len()).map_err(|_| Error::corrupt("record too large"))?;
    let mut packed = pack_value(json);
    if size == u32::MAX {
        codec::normalize_v7_record(&mut packed)?;
    }
    Ok(packed)
}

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
    if let Some(value) = table.get(by_name.as_slice()).map_err(storage)? {
        return id(value.value()).map(Some);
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
            // Reserve once for small objects, without preallocating
            // the entire original document for large records.
            if copied == 0 {
                compact.reserve(json.len().min(1024));
            }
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
        if self.field_ids
            && let Some(packed) = self.compact_record(db, json)?
        {
            return Ok(packed);
        }
        plain(json)
    }

    // Movement digests cover the exact portable LZ4 bytes. Some legacy
    // blocks decode to the same JSON but use a different LZ4 encoding.
    // Keep those blocks verbatim, including across a migration.
    pub(super) fn compact_portable(&self, db: &[u8], packed: &[u8]) -> Result<Option<Vec<u8>>> {
        if !can_intern(packed)? {
            return Ok(None);
        }
        let json = unpack_value(packed)?;
        if std::str::from_utf8(&json).is_err() || pack_value(&json) != packed {
            return Ok(None);
        }
        self.compact_record(db, &json)
    }

    fn compact_record(&self, db: &[u8], json: &[u8]) -> Result<Option<Vec<u8>>> {
        let mut table = self.table(STORE)?;
        let compact = substitute(json, |name| intern(&mut table, db, name))?;
        if compact.is_empty() {
            return Ok(None);
        }
        let size = u32::try_from(json.len()).map_err(|_| Error::corrupt("record too large"))?;
        let packed = pack_value(&compact);
        let mut out = Vec::with_capacity(TAG.len() + 4 + packed.len());
        out.extend_from_slice(TAG);
        out.extend_from_slice(&size.to_be_bytes());
        out.extend_from_slice(&packed);
        Ok(Some(out))
    }
}

pub(super) fn size(packed: &[u8]) -> Result<usize> {
    match packed.strip_prefix(TAG) {
        Some(body) => {
            let expected = Reader::new(body).u32()? as usize;
            // Even the shortest name plus colon takes three bytes. An
            // ID cannot make the compact payload larger than the JSON.
            if codec::unpacked_size(&body[4..])? > expected {
                return Err(Error::corrupt("compact record exceeds its original size"));
            }
            Ok(expected)
        }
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
        Ok(Some(plain(&self.unpack_record(&db, value)?)?))
    }
}

// Index bounded field IDs directly. A sparse scan only allocates the
// pages it visits, even when its first ID is near MAX_FIELDS.
const NAMES_PER_PAGE: usize = 32;
type NamePage = [Option<Box<[u8]>>; NAMES_PER_PAGE];

/// A dictionary belongs to one database in one transaction. Reuse names
/// across a scan, never across snapshots or a staged write's lifetime.
pub(super) struct Decoder<'a, F: ?Sized> {
    fields: &'a F,
    db: &'a [u8],
    names: Option<Vec<Option<Box<NamePage>>>>,
}

impl<'a, F: Fields + ?Sized> Decoder<'a, F> {
    pub(super) fn for_scan(fields: &'a F, db: &'a [u8]) -> Self {
        Self {
            fields,
            db,
            names: Some(Vec::new()),
        }
    }

    fn name(&mut self, bytes: &[u8]) -> Result<Cow<'_, [u8]>> {
        let id = id(bytes)?;
        if id >= MAX_FIELDS {
            return Err(Error::corrupt("bad field ID"));
        }
        let lookup = || {
            self.fields
                .lookup(&key(b'I', self.db, bytes)?)?
                .ok_or_else(|| Error::corrupt("unknown field ID"))
        };
        let Some(names) = &mut self.names else {
            return lookup().map(Cow::Owned);
        };
        let page = usize::from(id) / NAMES_PER_PAGE;
        if page >= names.len() {
            names.resize_with(page + 1, || None);
        }
        let slots = names[page].get_or_insert_with(Box::default);
        let name = match &mut slots[usize::from(id) % NAMES_PER_PAGE] {
            Some(name) => name,
            slot @ None => slot.insert(lookup()?.into_boxed_slice()),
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
        Ok(Some(plain(&self.unpack(value)?)?))
    }

    pub(super) fn unpack(&mut self, packed: &[u8]) -> Result<Vec<u8>> {
        let Some(body) = packed.strip_prefix(TAG) else {
            return unpack_value(packed);
        };
        let expected = size(packed)?;
        let compact = unpack_value(&body[4..])?;
        // Avoid trusting a corrupt outer length as an allocation size.
        let mut json = Vec::with_capacity(expected.min(compact.len().saturating_mul(2)));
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
                if enable == value.starts_with(TAG) || (enable && !can_intern(&value)?) {
                    continue;
                }
                let db = Reader::new(&key).sized()?;
                let replacement = if enable {
                    write.compact_portable(&db, &value)?
                } else {
                    Some(pack_value(&write.unpack_record(&db, &value)?))
                };
                if let Some(packed) = replacement {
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
    fn compact_length_must_fit_the_declared_json_budget() {
        let mut packed = TAG.to_vec();
        packed.extend_from_slice(&7u32.to_be_bytes());
        packed.extend_from_slice(&pack_value(&[b'a'; 4096]));
        assert!(size(&packed).is_err());
        assert!(size(&packed[..7]).is_err());
    }

    #[test]
    fn raw_imports_reject_file_local_field_ids_in_both_modes() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = GroupStore::create(dir.path().join("group.redb")).unwrap();
        let db = b"db";
        let key = encode_record_key(db, 1, b"k").unwrap();
        let packed = {
            let write = store.begin_write().unwrap();
            write.compact_record(db, ROW).unwrap().unwrap()
        };
        assert!(packed.starts_with(TAG));
        for enabled in [false, true] {
            store
                .migrate_record_fields(super::super::current_storage_contract(), enabled)
                .unwrap();
            let write = store.begin_write().unwrap();
            assert!(
                write
                    .put_db_raw(SnapshotTable::Records, &key, &packed)
                    .is_err()
            );
            assert!(write.get_record(db, 1, b"k").unwrap().is_none());
        }
    }

    #[test]
    fn alternative_lz4_blocks_survive_import_and_migration_verbatim() {
        use crate::movement::{Digest, RowChange, apply_changes, digest};
        use crate::snapshot::encode_snapshot;

        // A valid literal-only block, unlike the usual compressed ROW.
        let mut literal = (ROW.len() as u32).to_le_bytes().to_vec();
        literal.extend_from_slice(&[0xf0, (ROW.len() - 15) as u8]);
        literal.extend_from_slice(ROW);
        assert_eq!(unpack_value(&literal).unwrap(), ROW);
        assert_ne!(literal, pack_value(ROW));
        let db = b"db";
        let mut change = RowChange {
            table: SnapshotTable::Records,
            key: encode_record_key(db, 1, b"k").unwrap(),
            value: Some(literal),
        };
        let dir = tempfile::tempdir().unwrap();
        let mut store = GroupStore::create(dir.path().join("group.redb")).unwrap();
        let mut imported = Digest::default();
        for compact in [false, true] {
            let write = store.begin_write().unwrap();
            apply_changes(&write, db, std::slice::from_ref(&change), &mut imported).unwrap();
            write.commit().unwrap();
            let snapshot = encode_snapshot(&store, db).unwrap();
            assert_eq!(digest(&store.begin_read().unwrap(), db).unwrap(), imported);
            store
                .migrate_record_fields(super::super::current_storage_contract(), !compact)
                .unwrap();
            assert_eq!(encode_snapshot(&store, db).unwrap(), snapshot);
        }
        change.value = None;
        let write = store.begin_write().unwrap();
        apply_changes(&write, db, &[change], &mut imported).unwrap();
        assert_eq!(imported, Digest::default());
    }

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
        let mut decoder = Decoder::for_scan(&fields, b"a");
        for number in [MAX_FIELDS - 1, 0, 32, 31, MAX_FIELDS - 1] {
            decoder.name(&number.to_be_bytes()).unwrap();
        }
        assert!(decoder.name(&MAX_FIELDS.to_be_bytes()).is_err());
        assert_eq!(fields.0.get(), 6);
    }

    #[test]
    fn dictionary_and_both_stamp_encodings_survive_snapshot_and_repacking() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("group.redb");
        let mut store = GroupStore::create(&path).unwrap();
        let contract = super::super::current_storage_contract();
        store.migrate_record_fields(contract, true).unwrap();
        let plain = encode_record_key(b"a", 1, b"plain").unwrap();
        let fixed = encode_record_key(b"a", 1, b"fixed").unwrap();
        let compact = encode_record_key(b"a", 1, b"compact").unwrap();

        let w = store.begin_write().unwrap();
        w.put_record(b"a", 1, b"plain", ROW).unwrap();
        assert_eq!(w.record_stamp(&plain).unwrap(), Some(0));
        let stamped = [&[0xff; 4][..], &17u64.to_be_bytes(), &pack_value(ROW)].concat();
        w.put_db_raw(SnapshotTable::Records, &fixed, &stamped)
            .unwrap();
        w.put_record_at(b"a", 1, b"compact", ROW, Some(21)).unwrap();
        w.set_meta_u64(b"a", super::super::meta::REVISION, 21)
            .unwrap();
        w.commit().unwrap();
        let (meta, image) = crate::snapshot::encode_snapshot(&store, b"a").unwrap();

        let mut target = GroupStore::create(dir.path().join("target.redb")).unwrap();
        target.migrate_record_fields(contract, true).unwrap();
        crate::snapshot::apply_snapshot(&target, &meta, &image).unwrap();
        for enable in [true, false, true] {
            target.migrate_record_fields(contract, enable).unwrap();
            let read = target.begin_read().unwrap();
            for (key, stamp) in [(&plain, 0), (&fixed, 17), (&compact, 21)] {
                assert_eq!(read.get_stamped(key).unwrap(), Some((ROW.to_vec(), stamp)));
            }
        }
    }

    #[test]
    fn migration_resumes_without_changing_logical_rows_or_revisions() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("group.redb");
        let mut store = GroupStore::create(&path).unwrap();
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
        assert!(
            !store
                .rewrite_page(super::super::current_storage_contract(), true)
                .unwrap()
        );
        drop(store);
        store = GroupStore::open(&path).unwrap();
        assert!(store.claim_contract("other").unwrap().is_err());
        store
            .migrate_record_fields(super::super::current_storage_contract(), true)
            .unwrap();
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
        store
            .migrate_record_fields(super::super::current_storage_contract(), false)
            .unwrap();
        let write = store.begin_write().unwrap();
        assert_eq!(
            table_get(&write.table(RECORDS).unwrap(), &first)
                .unwrap()
                .unwrap(),
            pack_value(ROW)
        );
        assert_eq!(
            write.lookup(STORE_CONTRACT).unwrap().unwrap(),
            super::super::current_storage_contract().as_bytes()
        );
    }

    #[test]
    fn overlays_and_aborted_writes_never_expose_uncommitted_ids() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = GroupStore::create(dir.path().join("group.redb")).unwrap();
        store
            .migrate_record_fields(super::super::current_storage_contract(), true)
            .unwrap();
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
