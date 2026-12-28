//! Moving a database between groups: its rows exported a page at a
//! time, the exact difference between two reads of it, and a digest of
//! its rows that imports keep up to date as they apply.
//!
//! A logical database is a key range of its group's file, so a move
//! preserves row keys and values across the move: interned IDs,
//! revisions, receipts, retention state, timers and queues all move as
//! they are. Only the rows that describe the database's place in its
//! group stay behind ([`moves_with_database`]): its applied position,
//! history incarnation, placement and transaction lock. The destination
//! writes its own on activation.
//!
//! The digest is additive: the wrapping sum of a 128-bit hash of every
//! moving row (SHA-256 of its table, key and value, truncated). Putting
//! a row adds its hash after subtracting the one it replaces, deleting
//! subtracts it, so a destination knows the digest of what it holds
//! after every page, and a source computes its own in one scan. The
//! exceptional normalized v7 record hashes as its original physical bytes,
//! preserving earlier import seals across a file or snapshot upgrade.

use sha2::{Digest as _, Sha256};

use crate::error::{Error, Result};
use crate::storage::keys::{Reader, encode_db, encode_meta_key};
use crate::storage::{ReadTxn, Row, SnapshotTable, WriteTxn, meta};

/// Former record count, retained for source compatibility.
#[deprecated(note = "window size now follows the caller's byte budget")]
pub const PAGE_ROWS: usize = 4096;

/// One row to put (`value`) or delete (`None`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowChange {
    /// Its table.
    pub table: SnapshotTable,
    /// Its full table key.
    pub key: Vec<u8>,
    /// Its value, or `None` to delete it.
    pub value: Option<Vec<u8>>,
}

/// Where an export resumes: a table, and the last key it gave.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Cursor {
    /// Index into [`SnapshotTable::ALL`].
    pub table: usize,
    /// The last full key given in that table, hex.
    pub after: Option<String>,
}

/// One page of rows and where the next begins (`None`: the last).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    /// The changes, in key order per table.
    pub changes: Vec<RowChange>,
    /// The next page's cursor.
    pub next: Option<Cursor>,
}

/// The additive digest of a set of rows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Digest(pub u128);

impl Digest {
    /// As 32 hex digits.
    pub fn hex(self) -> String {
        format!("{:032x}", self.0)
    }

    /// From 32 hex digits.
    pub fn parse(text: &str) -> Result<Self> {
        u128::from_str_radix(text, 16)
            .map(Digest)
            .map_err(|_| Error::corrupt(format!("bad digest `{text}`")))
    }

    fn add(&mut self, hash: u128) {
        self.0 = self.0.wrapping_add(hash);
    }

    fn sub(&mut self, hash: u128) {
        self.0 = self.0.wrapping_sub(hash);
    }
}

/// The hash of one row in the digest.
pub fn row_hash(table: SnapshotTable, key: &[u8], value: &[u8]) -> u128 {
    let mut hasher = Sha256::new();
    hasher.update([table.tag()]);
    hasher.update((key.len() as u64).to_be_bytes());
    hasher.update(key);
    if table == SnapshotTable::Records
        && let Some((header, block)) = crate::storage::codec::original_v7_parts(value)
    {
        hasher.update(header);
        hasher.update(block);
    } else {
        hasher.update(value);
    }
    let bytes: [u8; 32] = hasher.finalize().into();
    u128::from_be_bytes(bytes[..16].try_into().expect("16 of 32 bytes"))
}

/// The meta rows that describe a database's place in its group, which
/// never move.
fn group_rows(db: &[u8]) -> Result<[Vec<u8>; 4]> {
    Ok([
        encode_meta_key(db, meta::APPLIED_LOG)?,
        encode_meta_key(db, meta::HISTORY_INCARNATION)?,
        encode_meta_key(db, meta::PLACEMENT)?,
        encode_meta_key(db, crate::txn::LOCK_ROW)?,
    ])
}

/// Whether a row moves with its database (see the module docs).
pub fn moves_with_database(stay: &[Vec<u8>; 4], table: SnapshotTable, key: &[u8]) -> bool {
    table != SnapshotTable::Meta || !stay.iter().any(|row| row.as_slice() == key)
}

/// The digest of every moving row of `db` in `read`.
pub fn digest(read: &ReadTxn, db: &[u8]) -> Result<Digest> {
    let stay = group_rows(db)?;
    let mut digest = Digest::default();
    for table in SnapshotTable::ALL {
        read.walk_db_raw(table, db, |key, value| {
            if moves_with_database(&stay, table, key) {
                digest.add(row_hash(table, key, value));
            }
            Ok(())
        })?;
    }
    Ok(digest)
}

fn decode_after(cursor: &Cursor) -> Result<Option<Vec<u8>>> {
    cursor
        .after
        .as_deref()
        .map(|hex| {
            crate::hex::decode(hex).ok_or_else(|| Error::corrupt("bad export cursor".to_string()))
        })
        .transpose()
}

fn cursor_at(table: usize, key: &[u8]) -> Cursor {
    Cursor {
        table,
        after: Some(crate::hex::encode(key)),
    }
}

/// A page may exceed its budget only for a single oversized row. Resume
/// at the last change sent, including when a merge stopped mid-window.
struct Builder {
    changes: Vec<RowChange>,
    remaining: usize,
}

impl Builder {
    fn new(max_bytes: usize) -> Self {
        Self {
            changes: Vec::new(),
            remaining: max_bytes,
        }
    }

    // Exports borrow from redb. The merge already owns its windows and
    // can move keys and values directly into the page.
    fn push<T: AsRef<[u8]> + Into<Vec<u8>>>(
        &mut self,
        table: SnapshotTable,
        key: T,
        value: Option<T>,
    ) -> bool {
        let size = key
            .as_ref()
            .len()
            .saturating_add(value.as_ref().map_or(0, |v| v.as_ref().len()));
        if !self.changes.is_empty() && size > self.remaining {
            return false;
        }
        self.changes.push(RowChange {
            table,
            key: key.into(),
            value: value.map(Into::into),
        });
        self.remaining = self.remaining.saturating_sub(size);
        self.remaining > 0
    }

    fn finish(self, more: bool) -> Page {
        let next = if more {
            self.changes
                .last()
                .map(|row| cursor_at(row.table.slot(), &row.key))
        } else {
            None
        };
        Page {
            changes: self.changes,
            next,
        }
    }
}

/// A page of `db`'s moving rows in `read`, as puts, from `cursor` (the
/// start when `None`), holding at most `max_bytes` of keys and values
/// (at least one row).
pub fn export_page(
    read: &ReadTxn,
    db: &[u8],
    cursor: Option<&Cursor>,
    max_bytes: usize,
) -> Result<Page> {
    let stay = group_rows(db)?;
    let mut page = Builder::new(max_bytes);
    let mut after = cursor.map(decode_after).transpose()?.flatten();
    for &table in SnapshotTable::ALL
        .iter()
        .skip(cursor.map_or(0, |c| c.table))
    {
        let mut more = false;
        read.walk_db_raw_from(table, db, after.as_deref(), |key, value| {
            if moves_with_database(&stay, table, key) {
                more = !page.push(table, key, Some(value));
            }
            Ok(!more)
        })?;
        if more {
            return Ok(page.finish(true));
        }
        after = None;
    }
    Ok(page.finish(false))
}

/// Keep each side's unread rows until consumed. With many large deletes
/// one window can advance repeatedly before the other moves at all.
struct Window {
    rows: std::iter::Peekable<std::vec::IntoIter<Row>>,
    after: Option<Vec<u8>>,
}

fn window(
    read: &ReadTxn,
    table: SnapshotTable,
    db: &[u8],
    after: Option<&[u8]>,
    max_bytes: usize,
) -> Result<Window> {
    let mut rows: Vec<Row> = Vec::new();
    let mut remaining = max_bytes;
    let mut bound = None;
    read.walk_db_raw_from(table, db, after, |key, value| {
        // Each side holds two Vec headers per row, even for empty values.
        let size = size_of::<Row>()
            .saturating_add(key.len())
            .saturating_add(value.len());
        if size > remaining
            && let Some((last, _)) = rows.last()
        {
            bound = Some(last.clone());
            return Ok(false);
        }
        remaining = remaining.saturating_sub(size);
        rows.push((key.to_vec(), value.to_vec()));
        if remaining == 0 {
            bound = Some(key.to_vec());
        }
        Ok(bound.is_none())
    })?;
    Ok(Window {
        rows: rows.into_iter().peekable(),
        after: bound,
    })
}

/// A page of differences from `base` to `current`, subject to the same
/// byte budget and single-row exception as [`export_page`].
pub fn diff_page(
    base: &ReadTxn,
    current: &ReadTxn,
    db: &[u8],
    cursor: Option<&Cursor>,
    max_bytes: usize,
) -> Result<Page> {
    let stay = group_rows(db)?;
    let mut page = Builder::new(max_bytes);
    let mut after = cursor.map(decode_after).transpose()?.flatten();
    for &table in SnapshotTable::ALL
        .iter()
        .skip(cursor.map_or(0, |c| c.table))
    {
        let mut now = window(current, table, db, after.as_deref(), max_bytes)?;
        let mut then = window(base, table, db, after.as_deref(), max_bytes)?;
        loop {
            // Compare only after both sides have a head or are exhausted.
            for (input, read) in [(&mut now, current), (&mut then, base)] {
                if input.rows.peek().is_none()
                    && let Some(key) = input.after.take()
                {
                    *input = window(read, table, db, Some(&key), max_bytes)?;
                }
            }
            let (key, value) = if let Some((key, value)) = now
                .rows
                .next_if(|(key, _)| then.rows.peek().is_none_or(|(old, _)| key <= old))
            {
                if let Some((_, old)) = then.rows.next_if(|(old, _)| *old == key)
                    && old == value
                {
                    continue;
                }
                (key, Some(value))
            } else if let Some((key, _)) = then.rows.next() {
                (key, None)
            } else {
                break;
            };
            if moves_with_database(&stay, table, &key) && !page.push(table, key, value) {
                return Ok(page.finish(true));
            }
        }
        after = None;
    }
    Ok(page.finish(false))
}

// A v10 page carries current, unambiguous record frames. Older producers
// used only bare SnapshotTable tags. A mark on the first tag costs no bytes
// and older readers reject it as an unknown table.
const CURRENT_PAGE: u8 = 0x80;

/// Encode changes for a log entry: a compact binary run, LZ4-packed.
pub fn encode_changes(changes: &[RowChange]) -> Vec<u8> {
    let mut raw = Vec::new();
    for change in changes {
        raw.push(change.table.tag());
        raw.extend_from_slice(&(change.key.len() as u32).to_be_bytes());
        raw.extend_from_slice(&change.key);
        match &change.value {
            Some(value) => {
                raw.push(1);
                raw.extend_from_slice(&(value.len() as u32).to_be_bytes());
                raw.extend_from_slice(value);
            }
            None => raw.push(0),
        }
    }
    if let Some(tag) = raw.first_mut() {
        *tag |= CURRENT_PAGE;
    }
    lz4_flex::compress_prepend_size(&raw)
}

/// Decode the physical rows in a page. Replay a durable import through
/// placement so its source-format provenance travels with the decoded rows.
pub fn decode_changes(packed: &[u8]) -> Result<Vec<RowChange>> {
    decode_page(packed).map(|(_, changes)| changes)
}

pub(crate) fn decode_page(packed: &[u8]) -> Result<(bool, Vec<RowChange>)> {
    // Validate the expansion bound before allocating and the exact size
    // after decoding, as for individual LZ4 records.
    let mut raw = crate::storage::codec::unpack_value(packed)
        .map_err(|error| Error::corrupt(format!("import page does not unpack: {error}")))?;
    let current_format = raw.first_mut().is_some_and(|tag| {
        let marked = *tag & CURRENT_PAGE != 0;
        *tag &= !CURRENT_PAGE;
        marked
    });
    let mut changes = Vec::new();
    let mut reader = Reader::new(&raw);
    while reader.remaining() != 0 {
        let table = SnapshotTable::from_tag(reader.byte()?)?;
        let key = reader.sized()?;
        let value = match reader.byte()? {
            0 => None,
            1 => Some(reader.sized()?),
            _ => return Err(Error::corrupt("invalid import row tag")),
        };
        changes.push(RowChange { table, key, value });
    }
    Ok((current_format, changes))
}

/// Archived pages do not carry a source format. Export and diff both deliver
/// all moving Meta rows before Records. A positive stamp in a serving source
/// always has its entity key, or the suspended predecessor key during restore.
/// A source with neither could only write an unstamped record. An empty
/// restore marker belongs to a database that has never been activated.
fn archived_record<'a>(
    write: &WriteTxn,
    db: &[u8],
    value: &'a [u8],
) -> Result<std::borrow::Cow<'a, [u8]>> {
    use crate::storage::codec::{could_be_v7_max, normalize_v7_record};

    if could_be_v7_max(value)
        && write.meta(db, meta::ENTITY_SECRET)?.is_none()
        && !write
            .meta(db, crate::entity::RESTORING_KEY)?
            .is_some_and(|key| !key.is_empty())
    {
        let mut bytes = value.to_vec();
        normalize_v7_record(&mut bytes)?;
        return Ok(bytes.into());
    }
    Ok(value.into())
}

/// Apply current-format imported changes to `db` inside `write`, keeping `digest` the
/// digest of `db`'s moving rows. Every key must lie in `db`'s range and
/// be a moving row: an import never writes another database's rows or
/// the destination's own group rows.
pub fn apply_changes(
    write: &WriteTxn,
    db: &[u8],
    changes: &[RowChange],
    digest: &mut Digest,
) -> Result<()> {
    apply_page(write, db, true, changes, digest)
}

pub(crate) fn apply_page(
    write: &WriteTxn,
    db: &[u8],
    current_format: bool,
    changes: &[RowChange],
    digest: &mut Digest,
) -> Result<()> {
    let scope = encode_db(db)?;
    let stay = group_rows(db)?;
    for change in changes {
        if !change.key.starts_with(&scope) || !moves_with_database(&stay, change.table, &change.key)
        {
            return Err(Error::corrupt(
                "an import row lies outside its database".to_string(),
            ));
        }
        if let Some(old) = write.get_db_raw(change.table, &change.key)? {
            digest.sub(row_hash(change.table, &change.key, &old));
        }
        match &change.value {
            Some(value) => {
                // The archived seal named these input bytes. A migrated
                // spelling contributes the same hash on subsequent removals.
                if !current_format && change.table == SnapshotTable::Records {
                    write.put_db_raw(
                        change.table,
                        &change.key,
                        &archived_record(write, db, value)?,
                    )?;
                } else {
                    write.put_db_raw(change.table, &change.key, value)?;
                }
                digest.add(row_hash(change.table, &change.key, value));
            }
            None => {
                write.delete_db_raw(change.table, &change.key)?;
            }
        }
    }
    Ok(())
}

/// Delete every moving row of `db` inside `write`, keeping its group
/// rows: an import starting over.
pub fn clear_moving_rows(write: &WriteTxn, db: &[u8]) -> Result<()> {
    let stay = group_rows(db)?;
    let kept: Vec<(Vec<u8>, Vec<u8>)> = stay
        .iter()
        .filter_map(|key| {
            write
                .get_db_raw(SnapshotTable::Meta, key)
                .transpose()
                .map(|value| value.map(|value| (key.clone(), value)))
        })
        .collect::<Result<_>>()?;
    write.clear_database(db)?;
    for (key, value) in kept {
        write.put_db_raw(SnapshotTable::Meta, &key, &value)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::placement::tests::test_store;

    fn put(
        store: &crate::storage::GroupStore,
        db: &[u8],
        collection: u32,
        key: &[u8],
        value: &[u8],
    ) {
        let write = store.begin_write().unwrap();
        write.put_record(db, collection, key, value).unwrap();
        write.commit().unwrap();
    }

    #[test]
    fn corrupt_import_lengths_are_rejected() {
        let mut packed = encode_changes(&[RowChange {
            table: SnapshotTable::Receipts,
            key: b"key".to_vec(),
            value: Some(b"receipt".to_vec()),
        }]);
        packed[0] += 1;
        assert!(decode_changes(&packed).is_err());
        packed[..4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(decode_changes(&packed).is_err());

        let mut raw = vec![SnapshotTable::Receipts.tag()];
        raw.extend_from_slice(&u32::MAX.to_be_bytes());
        assert!(decode_changes(&lz4_flex::compress_prepend_size(&raw)).is_err());
    }

    #[test]
    fn a_large_row_starts_its_own_input_window() {
        let source = test_store("move-window");
        let db = b"db";
        let write = source.store.begin_write().unwrap();
        write.put_receipt(db, b"a", b"tiny").unwrap();
        write.put_receipt(db, b"b", &[1; 4096]).unwrap();
        write.put_receipt(db, b"c", b"tiny").unwrap();
        write.commit().unwrap();
        let read = source.store.begin_read().unwrap();
        let next = |after| window(&read, SnapshotTable::Receipts, db, after, 64).unwrap();
        let mut first = next(None);
        assert_eq!(first.rows.len(), 1);
        assert_eq!(first.after.as_ref(), Some(&first.rows.peek().unwrap().0));
        let mut big = next(first.after.as_deref());
        assert_eq!(big.rows.len(), 1);
        assert_eq!(big.rows.peek().unwrap().1.len(), 4096);
        assert_eq!(big.after.as_ref(), Some(&big.rows.peek().unwrap().0));
        let last = next(big.after.as_deref());
        assert_eq!(last.rows.len(), 1);
        assert!(last.after.is_none());
    }

    #[test]
    fn input_windows_charge_row_storage_against_the_byte_budget() {
        let source = test_store("move-input-bytes");
        let db = b"db";
        let write = source.store.begin_write().unwrap();
        for n in 0..4097u32 {
            write.put_receipt(db, &n.to_be_bytes(), b"x").unwrap();
        }
        write.commit().unwrap();
        let read = source.store.begin_read().unwrap();
        let key = crate::storage::keys::encode_receipt_key(db, &0u32.to_be_bytes()).unwrap();
        let row_bytes = size_of::<Row>() + key.len() + 1;
        for count in [1, 2, 4097] {
            let input =
                window(&read, SnapshotTable::Receipts, db, None, count * row_bytes).unwrap();
            assert_eq!(input.rows.len(), count);
        }
    }

    #[test]
    fn only_the_first_table_tag_marks_a_current_page() {
        let changes = [
            RowChange {
                table: SnapshotTable::Meta,
                key: vec![b'a'],
                value: None,
            },
            RowChange {
                table: SnapshotTable::Records,
                key: vec![b'b'],
                value: None,
            },
        ];
        let historical = [0, 0, 0, 0, 1, b'a', 0, 3, 0, 0, 0, 1, b'b', 0];
        let packed = encode_changes(&changes);
        let mut current = historical;
        current[0] |= CURRENT_PAGE;
        assert_eq!(
            lz4_flex::decompress_size_prepended(&packed).unwrap(),
            current
        );
        assert!(SnapshotTable::from_tag(current[0]).is_err());
        assert_eq!(decode_page(&packed).unwrap(), (true, changes.to_vec()));
        let archive = lz4_flex::compress_prepend_size(&historical);
        assert_eq!(decode_page(&archive).unwrap(), (false, changes.to_vec()));
        current[7] |= CURRENT_PAGE;
        assert!(decode_page(&lz4_flex::compress_prepend_size(&current)).is_err());
        assert_eq!(decode_page(&encode_changes(&[])).unwrap(), (false, vec![]));
    }

    #[test]
    fn archived_import_preserves_v7_seals_and_positive_v8_stamps() {
        use crate::placement::{PlacementCommand, Stage};
        use crate::storage::codec::{record_frame, test_v7_block};
        use crate::storage::keys::encode_record_key;

        let db = b"acme";
        let key = encode_record_key(db, 3, b"0").unwrap();
        let historical = test_v7_block(u32::MAX);
        let stamp = u64::MAX - 1;
        let mut fixed = vec![0xff; 4];
        fixed.extend_from_slice(&stamp.to_be_bytes());
        fixed.extend_from_slice(&historical);
        for (marked, binding, expected_stamp) in [
            (false, None, 0),
            (false, Some((crate::entity::RESTORING_KEY, &[][..])), 0),
            (false, Some((meta::ENTITY_SECRET, &[1; 32][..])), stamp),
            (
                false,
                Some((crate::entity::RESTORING_KEY, &[2; 32][..])),
                stamp,
            ),
            // A current source can carry a stamped row independent of its
            // key metadata, e.g. through a low-level physical import.
            (true, None, stamp),
        ] {
            let input = if expected_stamp == 0 {
                &historical
            } else {
                &fixed
            };
            // Independent historical hash, including the unmodified physical
            // value. The later seal and deletion have to agree with it.
            let mut original = Sha256::new();
            original.update([SnapshotTable::Records.tag()]);
            original.update((key.len() as u64).to_be_bytes());
            original.update(&key);
            original.update(input);
            let archived = Digest(u128::from_be_bytes(
                original.finalize()[..16].try_into().unwrap(),
            ));
            let target = test_store("move-legacy-max");
            let write = target.store.begin_write().unwrap();
            let mut changes = vec![RowChange {
                table: SnapshotTable::Meta,
                key: encode_meta_key(db, meta::REVISION).unwrap(),
                value: Some(u64::MAX.to_be_bytes().to_vec()),
            }];
            if let Some((name, value)) = binding {
                changes.push(RowChange {
                    table: SnapshotTable::Meta,
                    key: encode_meta_key(db, name).unwrap(),
                    value: Some(value.to_vec()),
                });
            }
            let mut meta_hash = Digest::default();
            for meta in &changes {
                meta_hash.add(row_hash(
                    meta.table,
                    &meta.key,
                    meta.value.as_ref().unwrap(),
                ));
            }
            changes.push(RowChange {
                table: SnapshotTable::Records,
                key: key.clone(),
                value: Some(input.to_vec()),
            });
            let mut page = encode_changes(&changes);
            if !marked {
                // Exactly the archived wire layout. Only the leading table
                // tag changed when explicit provenance was introduced.
                let mut raw = lz4_flex::decompress_size_prepended(&page).unwrap();
                assert_eq!(raw[0], CURRENT_PAGE | SnapshotTable::Meta.tag());
                raw[0] = SnapshotTable::Meta.tag();
                page = lz4_flex::compress_prepend_size(&raw);
            }
            // Compression of the enclosing page makes even this maximum v7
            // logical record transferable within the default page budget.
            assert!(page.len() < 1024 * 1024);
            let mut digest = meta_hash;
            digest.add(archived.0);
            let apply = |position, command| {
                crate::placement::apply(&write, db, &command, position)
                    .unwrap()
                    .0
                    .unwrap()
            };
            apply(
                1,
                PlacementCommand::ImportBegin {
                    epoch: 2,
                    op: "move".into(),
                    source: "east".into(),
                    stage: Stage::Rest,
                    keep: false,
                },
            );
            apply(
                2,
                PlacementCommand::ImportRows {
                    epoch: 2,
                    op: "move".into(),
                    page: 0,
                    rows: crate::hex::encode(&page),
                },
            );
            apply(
                3,
                PlacementCommand::ImportSeal {
                    epoch: 2,
                    op: "move".into(),
                    revision: u64::MAX,
                    digest: digest.hex(),
                },
            );
            let installed = write
                .get_db_raw(SnapshotTable::Records, &key)
                .unwrap()
                .unwrap();
            assert_eq!(record_frame(&installed).unwrap().revision, expected_stamp);
            assert_eq!(record_frame(&installed).unwrap().size(), u32::MAX as usize);
            assert_eq!(installed == *input, expected_stamp != 0);
            assert_eq!(
                row_hash(SnapshotTable::Records, &key, &installed),
                archived.0
            );
            if expected_stamp == 0 {
                assert_ne!(
                    row_hash(SnapshotTable::Code, &key, &installed),
                    row_hash(SnapshotTable::Code, &key, input)
                );
            }
            write.commit().unwrap();
            if marked {
                let (header, bytes) = crate::snapshot::encode_snapshot(&target.store, db).unwrap();
                let restored = test_store("move-current-snapshot");
                crate::snapshot::apply_snapshot(&restored.store, &header, &bytes).unwrap();
                let txn = restored.store.begin_write().unwrap();
                assert_eq!(txn.record_stamp(&key).unwrap(), Some(stamp));
                assert_eq!(
                    txn.get_db_raw(SnapshotTable::Records, &key)
                        .unwrap()
                        .as_ref(),
                    Some(input)
                );
            }
            let write = target.store.begin_write().unwrap();
            let delete = RowChange {
                table: SnapshotTable::Records,
                key: key.clone(),
                value: None,
            };
            apply_changes(&write, db, &[delete], &mut digest).unwrap();
            assert_eq!(digest, meta_hash);
        }
    }

    #[test]
    fn byte_limits_resume_asymmetric_windows_without_skipping_changes() {
        let source = test_store("move-budget");
        let store = &source.store;
        let db = b"db";
        let write = store.begin_write().unwrap();
        for n in 0..100u8 {
            write
                .put_receipt(db, &[n], &vec![n; if n % 5 == 0 { 350 } else { 23 }])
                .unwrap();
        }
        write.commit().unwrap();
        let base = store.begin_read().unwrap();
        let write = store.begin_write().unwrap();
        for n in 0..120u8 {
            match n % 4 {
                0 => {
                    write.delete_receipt(db, &[n]).unwrap();
                }
                1 => write.put_receipt(db, &[n], &[n; 200]).unwrap(),
                2 => write.put_receipt(db, &[n], &[n; 7]).unwrap(),
                _ => {}
            }
        }
        write.commit().unwrap();
        let current = store.begin_read().unwrap();
        for delta in [false, true] {
            let get = |cursor: Option<&Cursor>, budget| {
                if delta {
                    diff_page(&base, &current, db, cursor, budget).unwrap()
                } else {
                    export_page(&current, db, cursor, budget).unwrap()
                }
            };
            let expected = get(None, usize::MAX).changes;
            for budget in [0, 1, 64, 256, 511] {
                let mut cursor = None;
                let mut rows = Vec::new();
                loop {
                    let page = get(cursor.as_ref(), budget);
                    let size: usize = page
                        .changes
                        .iter()
                        .map(|r| r.key.len() + r.value.as_ref().map_or(0, Vec::len))
                        .sum();
                    assert!(size <= budget || page.changes.len() == 1);
                    rows.extend(page.changes);
                    assert!(rows.len() <= expected.len());
                    let Some(next) = page.next else { break };
                    assert_ne!(cursor.as_ref(), Some(&next));
                    cursor = Some(next);
                }
                assert_eq!(rows, expected);
            }
        }
    }

    #[test]
    fn pages_diffs_and_digests_reproduce_the_source() {
        let source = test_store("move-source");
        let source = &source.store;
        for index in 0..50u32 {
            put(
                source,
                b"acme",
                1,
                format!("k{index:03}").as_bytes(),
                b"\"v\"",
            );
        }
        put(source, b"other", 1, b"k", b"\"never moves\"");
        let write = source.begin_write().unwrap();
        write.set_meta_u64(b"acme", meta::APPLIED_LOG, 99).unwrap();
        write.set_meta_u64(b"acme", meta::REVISION, 7).unwrap();
        write.commit().unwrap();
        let base = source.begin_read().unwrap();
        // Changes after the base: an update, an insert, a delete.
        put(source, b"acme", 1, b"k001", b"\"changed\"");
        put(source, b"acme", 1, b"k999", b"\"new\"");
        let write = source.begin_write().unwrap();
        write.delete_record(b"acme", 1, b"k002").unwrap();
        write.commit().unwrap();
        let frozen = source.begin_read().unwrap();

        let destination = test_store("move-destination");
        let destination = &destination.store;
        let mut digest = Digest::default();
        // The base, in small pages.
        let mut cursor = None;
        let mut pages = 0;
        loop {
            let page = export_page(&base, b"acme", cursor.as_ref(), 64).unwrap();
            let changes = decode_changes(&encode_changes(&page.changes)).unwrap();
            let write = destination.begin_write().unwrap();
            apply_changes(&write, b"acme", &changes, &mut digest).unwrap();
            write.commit().unwrap();
            pages += 1;
            match page.next {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        assert!(pages > 5, "{pages} pages");
        assert_eq!(digest, super::digest(&base, b"acme").unwrap());
        // The delta, in small pages, brings it to the frozen state.
        let mut cursor = None;
        loop {
            let page = diff_page(&base, &frozen, b"acme", cursor.as_ref(), 16).unwrap();
            let write = destination.begin_write().unwrap();
            apply_changes(&write, b"acme", &page.changes, &mut digest).unwrap();
            write.commit().unwrap();
            match page.next {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        assert_eq!(digest, super::digest(&frozen, b"acme").unwrap());
        let read = destination.begin_read().unwrap();
        assert_eq!(super::digest(&read, b"acme").unwrap(), digest);
        assert_eq!(
            read.get_record(b"acme", 1, b"k001").unwrap().as_deref(),
            Some(&b"\"changed\""[..])
        );
        assert!(read.get_record(b"acme", 1, b"k002").unwrap().is_none());
        // Group rows stayed behind; the revision moved; nothing else did.
        assert_eq!(read.meta_u64(b"acme", meta::APPLIED_LOG).unwrap(), 0);
        assert_eq!(read.meta_u64(b"acme", meta::REVISION).unwrap(), 7);
        assert!(read.get_record(b"other", 1, b"k").unwrap().is_none());
        // A row outside the database is refused.
        let write = destination.begin_write().unwrap();
        let stray = RowChange {
            table: SnapshotTable::Records,
            key: encode_db(b"other").unwrap(),
            value: Some(b"x".to_vec()),
        };
        assert!(apply_changes(&write, b"acme", &[stray], &mut digest).is_err());
    }
}
