//! Moving a database between groups: its rows exported a page at a
//! time, the exact difference between two reads of it, and a digest of
//! its rows that imports keep up to date as they apply.
//!
//! A logical database is a key range of its group's file, so a move
//! carries rows verbatim and never rewrites a key: interned IDs,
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
//! after every page at constant cost per row, and a source computes its
//! own in one scan.

use sha2::{Digest as _, Sha256};

use crate::error::{Error, Result};
use crate::storage::keys::{encode_db, encode_meta_key};
use crate::storage::{ReadTxn, Row, SnapshotTable, WriteTxn, meta};

/// Row cap on each input window of a difference scan.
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
    hasher.update(value);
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

    fn push(&mut self, table: SnapshotTable, key: &[u8], value: Option<&[u8]>) -> bool {
        let size = key.len().saturating_add(value.map_or(0, <[u8]>::len));
        if !self.changes.is_empty() && size > self.remaining {
            return false;
        }
        self.changes.push(RowChange {
            table,
            key: key.to_vec(),
            value: value.map(<[u8]>::to_vec),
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

/// Each side of the merge has its own byte and row budget. A stopped
/// walk proves coverage only through its last key, even with few rows.
fn window(
    read: &ReadTxn,
    table: SnapshotTable,
    db: &[u8],
    after: Option<&[u8]>,
    max_bytes: usize,
) -> Result<(Vec<Row>, Option<Vec<u8>>)> {
    let mut rows = Vec::new();
    let mut remaining = max_bytes;
    let mut bound = None;
    read.walk_db_raw_from(table, db, after, |key, value| {
        remaining = remaining
            .saturating_sub(key.len())
            .saturating_sub(value.len());
        rows.push((key.to_vec(), value.to_vec()));
        if remaining == 0 || rows.len() == PAGE_ROWS {
            bound = Some(key.to_vec());
        }
        Ok(bound.is_none())
    })?;
    Ok((rows, bound))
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
        loop {
            let (now, now_bound) = window(current, table, db, after.as_deref(), max_bytes)?;
            let (then, then_bound) = window(base, table, db, after.as_deref(), max_bytes)?;
            // Never infer a deletion past the shorter window's coverage.
            let bound = now_bound.into_iter().chain(then_bound).min();
            let within = |(key, _): &&Row| bound.as_ref().is_none_or(|end| key <= end);
            let mut now = now.iter().take_while(within).peekable();
            let mut then = then.iter().take_while(within).peekable();
            while now.peek().is_some() || then.peek().is_some() {
                let (key, value) = match (now.peek().copied(), then.peek().copied()) {
                    (Some((key, value)), Some((old_key, old))) if key == old_key => {
                        now.next();
                        then.next();
                        if value == old {
                            continue;
                        }
                        (key, Some(value.as_slice()))
                    }
                    (Some((key, value)), other) if other.is_none_or(|(old, _)| key < old) => {
                        now.next();
                        (key, Some(value.as_slice()))
                    }
                    (_, Some((key, _))) => {
                        then.next();
                        (key, None)
                    }
                    _ => unreachable!("one of the windows has a row"),
                };
                if moves_with_database(&stay, table, key) && !page.push(table, key, value) {
                    return Ok(page.finish(true));
                }
            }
            after = bound;
            if after.is_none() {
                break;
            }
        }
    }
    Ok(page.finish(false))
}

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
    lz4_flex::compress_prepend_size(&raw)
}

/// Decode what [`encode_changes`] wrote.
pub fn decode_changes(packed: &[u8]) -> Result<Vec<RowChange>> {
    let corrupt = || Error::corrupt("truncated import page".to_string());
    let raw = lz4_flex::decompress_size_prepended(packed)
        .map_err(|error| Error::corrupt(format!("import page does not unpack: {error}")))?;
    let mut changes = Vec::new();
    let mut at = 0usize;
    let take = |at: &mut usize, len: usize| -> Result<&[u8]> {
        let bytes = raw.get(*at..*at + len).ok_or_else(corrupt)?;
        *at += len;
        Ok(bytes)
    };
    while at < raw.len() {
        let table = SnapshotTable::from_tag(take(&mut at, 1)?[0])?;
        let len = u32::from_be_bytes(take(&mut at, 4)?.try_into().expect("4 bytes")) as usize;
        let key = take(&mut at, len)?.to_vec();
        let value = match take(&mut at, 1)?[0] {
            0 => None,
            1 => {
                let len =
                    u32::from_be_bytes(take(&mut at, 4)?.try_into().expect("4 bytes")) as usize;
                Some(take(&mut at, len)?.to_vec())
            }
            _ => return Err(corrupt()),
        };
        changes.push(RowChange { table, key, value });
    }
    Ok(changes)
}

/// Apply imported changes to `db` inside `write`, keeping `digest` the
/// digest of `db`'s moving rows. Every key must lie in `db`'s range and
/// be a moving row: an import never writes another database's rows or
/// the destination's own group rows.
pub fn apply_changes(
    write: &WriteTxn,
    db: &[u8],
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
                write.put_db_raw(change.table, &change.key, value)?;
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
