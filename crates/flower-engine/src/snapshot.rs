//! Database snapshots: consistent immutable views for Raft catch-up,
//! sync-down after log purge, and backups.
//!
//! A snapshot captures one database's ten tables under a single pinned
//! read transaction, so the view is consistent without blocking writers.
//! The payload carries full table keys and verbatim values, including
//! the `meta` rows that record the revision, applied log position and
//! history incarnation the view was taken at. Staging and garbage
//! collection rows travel with the snapshot, so a backfill or a
//! retirement resumes on the receiving node instead of stranding
//! partial structures.
//!
//! Snapshots frame as checksummed chunks for streaming transports. The
//! checksum is FNV-1a over the chunk bytes: corruption detection, not
//! authentication (transports authenticate separately), graduating to a
//! cryptographic hash with the crypto lane.
//!
//! Installs are generation-fenced and atomic. An install whose
//! incarnation differs from local history applies unconditionally and
//! adopts the new incarnation: a restored history invalidates every
//! local position. Otherwise the snapshot's applied position must not
//! be behind the local one. Only a later group snapshot can prove that
//! a placement change cleared the database's position.
//! The wipe and the write share one transaction: installs never
//! partially apply.
//!
//! [`Snapshot`] streams borrowed rows directly from a pinned read.
//! Callers that need an owned payload can use [`encode_snapshot_in`].

#[cfg(feature = "snapshot-transport")]
pub mod transport;

use std::io::{self, Read, Write};

use crate::error::{Error, Result};
use crate::placement::{self, Placement};
use crate::storage::keys::{Reader, push_count, push_sized, push_u32, push_u64};
use crate::storage::{GroupStore, ReadTxn, SnapshotTable, WriteTxn, meta};

/// Snapshot payload tag.
const SNAPSHOT_TAG: u8 = flower_protocol::VALUE_FORMAT;
/// Snapshot file framing tag.
const FILE_TAG: u8 = 0x01;
/// Default chunk payload length.
pub const SNAPSHOT_CHUNK_LEN: usize = 64 * 1024;

/// A snapshot's fencing metadata, duplicated from its payload `meta`
/// rows so receivers fence before decoding the body.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SnapshotMeta {
    /// Database identifier bytes.
    pub db: Vec<u8>,
    /// Committed revision the view was taken at.
    pub revision: u64,
    /// Applied log position the view was taken at.
    pub applied_log: u64,
    /// History incarnation the view belongs to.
    pub incarnation: u64,
}

/// Encode one database as a snapshot payload under a single pinned
/// read. Returns the fencing metadata plus the payload bytes.
pub fn encode_snapshot(store: &GroupStore, db: &[u8]) -> Result<(SnapshotMeta, Vec<u8>)> {
    encode_snapshot_in(&store.begin_read()?, db)
}

/// Encode one database from a caller's pinned read: every database
/// encoded from one read shares its moment, however long the encoding
/// takes and whatever commits meanwhile.
pub fn encode_snapshot_in(read: &ReadTxn, db: &[u8]) -> Result<(SnapshotMeta, Vec<u8>)> {
    let snapshot = Snapshot::new(read, db)?;
    let mut payload = Vec::new();
    snapshot.write_to(&mut payload)?;
    Ok((snapshot.meta, payload))
}

/// A database view whose fencing metadata and payload share one pinned read.
pub struct Snapshot<'a> {
    read: &'a ReadTxn,
    meta: SnapshotMeta,
}

impl<'a> Snapshot<'a> {
    /// Capture the header before writing any rows.
    pub fn new(read: &'a ReadTxn, db: &[u8]) -> Result<Self> {
        let meta = SnapshotMeta {
            db: db.to_vec(),
            revision: read.meta_u64(db, meta::REVISION)?,
            applied_log: read.meta_u64(db, meta::APPLIED_LOG)?,
            incarnation: read.meta_u64(db, meta::HISTORY_INCARNATION)?,
        };
        Ok(Self { read, meta })
    }

    /// The fencing metadata for this view.
    pub fn meta(&self) -> &SnapshotMeta {
        &self.meta
    }

    /// Stream the engine payload, without buffering a table.
    pub fn write_to(&self, out: impl Write) -> Result<()> {
        self.write_with_records(out, write_row)
    }

    /// Keep the logical snapshot framing while allowing a columnar
    /// transport to batch the records of each collection separately.
    pub fn write_with_records<W: Write>(
        &self,
        mut out: W,
        mut record: impl FnMut(&mut W, &[u8], &[u8]) -> io::Result<()>,
    ) -> Result<()> {
        let meta = &self.meta;
        let mut header = vec![SNAPSHOT_TAG];
        push_sized(&mut header, &meta.db)?;
        push_u64(&mut header, meta.revision);
        push_u64(&mut header, meta.applied_log);
        push_u64(&mut header, meta.incarnation);
        push_count(&mut header, SnapshotTable::ALL.len())?;
        out.write_all(&header).map_err(output_error)?;
        for table in SnapshotTable::ALL {
            let count = self.read.count_db_rows(table, &meta.db)?;
            out.write_all(&[table.tag()]).map_err(output_error)?;
            out.write_all(&count.to_be_bytes()).map_err(output_error)?;
            self.read.walk_db_raw(table, &meta.db, |key, value| {
                if table == SnapshotTable::Records {
                    record(&mut out, key, value)
                } else {
                    write_row(&mut out, key, value)
                }
                .map_err(output_error)
            })?;
        }
        Ok(())
    }
}

/// One length-prefixed key and value in an engine snapshot.
pub fn write_row(out: &mut impl Write, key: &[u8], value: &[u8]) -> io::Result<()> {
    for bytes in [key, value] {
        let len = u32::try_from(bytes.len()).map_err(io::Error::other)?;
        out.write_all(&len.to_be_bytes())?;
        out.write_all(bytes)?;
    }
    Ok(())
}

fn output_error(error: io::Error) -> Error {
    Error::storage(format!("writing snapshot: {error}"))
}

/// Frame a payload as a checksummed chunk file for streaming.
pub fn encode_snapshot_file(meta: &SnapshotMeta, payload: &[u8]) -> Result<Vec<u8>> {
    encode_snapshot_file_chunked(meta, payload, SNAPSHOT_CHUNK_LEN)
}

/// Frame a payload with an explicit chunk length, for tests.
pub fn encode_snapshot_file_chunked(
    meta: &SnapshotMeta,
    payload: &[u8],
    chunk_len: usize,
) -> Result<Vec<u8>> {
    let chunk_len = chunk_len.max(1);
    let total = payload.len().div_ceil(chunk_len).max(1) as u32;
    let mut file = Vec::new();
    file.push(FILE_TAG);
    push_sized(&mut file, &meta.db)?;
    push_u64(&mut file, meta.revision);
    push_u64(&mut file, meta.applied_log);
    push_u64(&mut file, meta.incarnation);
    push_u32(&mut file, total);
    if payload.is_empty() {
        push_chunk(&mut file, 0, total, &[])?;
    } else {
        for (index, bytes) in payload.chunks(chunk_len).enumerate() {
            push_chunk(&mut file, index as u32, total, bytes)?;
        }
    }
    Ok(file)
}

/// Decode and verify a chunk file back into metadata plus payload.
pub fn decode_snapshot_file(bytes: &[u8]) -> Result<(SnapshotMeta, Vec<u8>)> {
    let mut reader = Reader::new(bytes);
    match reader.byte()? {
        FILE_TAG => {}
        _ => return Err(Error::corrupt("unknown snapshot file tag".to_string())),
    }
    let meta = SnapshotMeta {
        db: reader.sized()?,
        revision: reader.u64()?,
        applied_log: reader.u64()?,
        incarnation: reader.u64()?,
    };
    let total = reader.u32()?;
    if total == 0 {
        return Err(Error::corrupt("snapshot file has no chunks".to_string()));
    }
    let mut payload = Vec::new();
    for index in 0..total {
        let seen = reader.u32()?;
        let seen_total = reader.u32()?;
        let checksum = reader.u64()?;
        let chunk = reader.sized()?;
        if seen != index || seen_total != total {
            return Err(Error::corrupt("snapshot chunks out of order".to_string()));
        }
        if checksum != chunk_checksum(seen, seen_total, &chunk) {
            return Err(Error::corrupt(
                "snapshot chunk checksum mismatch".to_string(),
            ));
        }
        payload.extend_from_slice(&chunk);
    }
    if reader.pos() != bytes.len() {
        return Err(Error::corrupt("trailing snapshot file bytes".to_string()));
    }
    Ok((meta, payload))
}

/// Install a snapshot payload atomically: fence on incarnation and
/// applied position, wipe the database, then write every row in one
/// transaction. The header metadata must match the payload's `meta`
/// rows.
pub fn apply_snapshot(store: &GroupStore, meta: &SnapshotMeta, payload: &[u8]) -> Result<()> {
    apply_snapshot_from(store, meta, payload)
}

/// Install from a stream with one reusable row buffer. All checks, including
/// the end of the stream and the restored fencing values, precede commit.
pub fn apply_snapshot_from(
    store: &GroupStore,
    meta: &SnapshotMeta,
    payload: impl Read,
) -> Result<()> {
    let write = store.begin_write()?;
    apply_snapshot_in(&write, meta, payload)?;
    write.commit()
}

/// Stage a view in a caller's transaction. This lets a replica commit
/// several views together after checking the enclosing stream's checksum.
/// Discard the whole transaction on any error.
pub fn apply_snapshot_in(write: &WriteTxn, meta: &SnapshotMeta, payload: impl Read) -> Result<()> {
    apply_group_snapshot_in(write, meta, payload, 0)
}

/// Stage a view from a group snapshot whose covering index the caller
/// has checked against the local group position. Zero provides no proof
/// of a later placement change. Discard the transaction on any error.
pub fn apply_group_snapshot_in(
    write: &WriteTxn,
    meta: &SnapshotMeta,
    payload: impl Read,
    group_index: u64,
) -> Result<()> {
    install(write, meta, payload, group_index, SNAPSHOT_TAG)
}

/// A state-17 backup cannot carry counted indexes.
pub const CAN_IMPORT_UNSTAMPED: bool = !flower_protocol::RANKED_PAGES;

/// Offline upgrade from a complete, verified state-17 backup. The old
/// payload contains plain size-prefixed LZ4 records. Live sync and peer
/// snapshots must always use the current tag.
pub fn restore_unstamped_snapshot(
    store: &GroupStore,
    meta: &SnapshotMeta,
    payload: impl Read,
) -> Result<()> {
    if !CAN_IMPORT_UNSTAMPED {
        return Err(Error::storage("ranked indexes require a logical import"));
    }
    let write = store.begin_write()?;
    install(&write, meta, payload, 0, 1)?;
    write.commit()
}

fn install(
    write: &WriteTxn,
    meta: &SnapshotMeta,
    payload: impl Read,
    group_index: u64,
    expected: u8,
) -> Result<()> {
    let mut reader = PayloadReader(payload);
    if reader.fixed::<1>()? != [expected] {
        return Err(Error::corrupt("unknown snapshot tag"));
    }
    let mut key = Vec::new();
    let mut value = Vec::new();
    reader.sized(&mut key)?;
    if key != meta.db
        || u64::from_be_bytes(reader.fixed()?) != meta.revision
        || u64::from_be_bytes(reader.fixed()?) != meta.applied_log
        || u64::from_be_bytes(reader.fixed()?) != meta.incarnation
    {
        return Err(Error::corrupt("snapshot header disagrees with its payload"));
    }
    let local_incarnation = write.meta_u64(&meta.db, meta::HISTORY_INCARNATION)?;
    let local_applied = write.meta_u64(&meta.db, meta::APPLIED_LOG)?;
    let behind = meta.incarnation == local_incarnation && meta.applied_log < local_applied;
    let stale = || {
        Error::corrupt(format!(
            "snapshot at {} is behind local {}",
            meta.applied_log, local_applied
        ))
    };
    let old_epoch = if behind {
        if meta.applied_log != 0 || group_index <= local_applied {
            return Err(stale());
        }
        placement::read_in(write, &meta.db)?.map(|p| p.epoch())
    } else {
        None
    };
    let scope = crate::storage::keys::encode_db(&meta.db)?;
    write.clear_database(&meta.db)?;
    // Both the original and streaming encoders emit every table once,
    // including empty ones. Never replace a database from a partial set.
    let mut seen = [false; SnapshotTable::ALL.len()];
    for _ in 0..reader.u32()? {
        let table = SnapshotTable::from_tag(reader.fixed::<1>()?[0])?;
        if std::mem::replace(&mut seen[table.slot()], true) {
            return Err(Error::corrupt("duplicate snapshot table"));
        }
        for _ in 0..reader.u32()? {
            reader.sized(&mut key)?;
            if !key.starts_with(&scope) {
                return Err(Error::corrupt("snapshot row lies outside its database"));
            }
            reader.sized(&mut value)?;
            if expected == 1 && table == SnapshotTable::Records {
                // A largest-possible size prefix is also the fixed stamp tag.
                crate::storage::codec::normalize_v7_record(&mut value)?;
                if crate::storage::codec::record_frame(&value)?.revision != 0 {
                    return Err(Error::corrupt("unexpected stamp in legacy snapshot"));
                }
            }
            write.put_db_raw(table, &key, &value)?;
        }
    }
    if seen.contains(&false) {
        return Err(Error::corrupt("missing snapshot table"));
    }
    if reader.0.read(&mut [0]).map_err(input_error)? != 0 {
        return Err(Error::corrupt("trailing snapshot bytes"));
    }
    // Read back the exact rows that would commit, including the usual
    // zero default for missing scalars.
    for (name, expected) in [
        (meta::REVISION, meta.revision),
        (meta::APPLIED_LOG, meta.applied_log),
        (meta::HISTORY_INCARNATION, meta.incarnation),
    ] {
        if write.meta_u64(&meta.db, name)? != expected {
            return Err(Error::corrupt(
                "snapshot header disagrees with its meta rows",
            ));
        }
    }
    if behind {
        // Discard and Retire wipe APPLIED_LOG. A later move back can
        // already be copying rows, but only activation sets it again.
        // Verify the actual placement row before accepting a reset.
        let reset = match placement::read_in(write, &meta.db)? {
            Some(Placement::Retired { epoch, .. }) => {
                meta.revision == 0 && old_epoch.is_none_or(|old| epoch >= old)
            }
            Some(
                Placement::Importing { epoch, .. }
                | Placement::Copied { epoch, .. }
                | Placement::Staged { epoch, .. },
            ) => old_epoch.is_none_or(|old| epoch > old),
            _ => false,
        };
        if !reset {
            return Err(stale());
        }
    }
    Ok(())
}

/// Do not reserve a claimed component length before its bytes arrive.
struct PayloadReader<R>(R);

impl<R: Read> PayloadReader<R> {
    fn fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut bytes = [0; N];
        self.0.read_exact(&mut bytes).map_err(input_error)?;
        Ok(bytes)
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.fixed()?))
    }

    fn sized(&mut self, buf: &mut Vec<u8>) -> Result<()> {
        let len = u64::from(self.u32()?);
        buf.clear();
        let mut bytes = self.0.by_ref().take(len);
        bytes.read_to_end(buf).map_err(input_error)?;
        if bytes.limit() != 0 {
            return Err(Error::corrupt("truncated encoding"));
        }
        Ok(())
    }
}

fn input_error(error: io::Error) -> Error {
    match error.kind() {
        io::ErrorKind::UnexpectedEof => Error::corrupt("truncated encoding"),
        io::ErrorKind::InvalidData => Error::corrupt(error.to_string()),
        _ => Error::storage(format!("reading snapshot: {error}")),
    }
}

/// Append one framed chunk with its checksum.
fn push_chunk(file: &mut Vec<u8>, index: u32, total: u32, bytes: &[u8]) -> Result<()> {
    push_u32(file, index);
    push_u32(file, total);
    push_u64(file, chunk_checksum(index, total, bytes));
    push_sized(file, bytes)
}

/// FNV-1a over the chunk header plus bytes: corruption detection, not
/// authentication.
fn chunk_checksum(index: u32, total: u32, bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in index
        .to_be_bytes()
        .into_iter()
        .chain(total.to_be_bytes())
        .chain(bytes.iter().copied())
    {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_path(test: &str) -> std::path::PathBuf {
        let mut path = std::env::temp_dir();
        path.push(format!("flower-snapshot-{test}-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        path
    }

    #[test]
    fn files_round_trip_chunked() {
        let meta = SnapshotMeta {
            db: b"db".to_vec(),
            revision: 3,
            applied_log: 9,
            incarnation: 1,
        };
        let payload = vec![7u8; 300];
        let file = encode_snapshot_file_chunked(&meta, &payload, 64).unwrap();
        let (decoded_meta, decoded_payload) = decode_snapshot_file(&file).unwrap();
        assert_eq!(decoded_meta, meta);
        assert_eq!(decoded_payload, payload);
    }

    #[test]
    fn files_reject_corruption() {
        let meta = SnapshotMeta {
            db: b"db".to_vec(),
            revision: 3,
            applied_log: 9,
            incarnation: 1,
        };
        let mut file = encode_snapshot_file_chunked(&meta, &[1u8; 100], 32).unwrap();
        let last = file.len() - 1;
        file[last] ^= 0xFF;
        assert!(decode_snapshot_file(&file).is_err());
    }

    #[test]
    fn snapshots_round_trip_one_database() {
        let path = temp_path("roundtrip");
        let store = GroupStore::create(&path).unwrap();
        let write = store.begin_write().unwrap();
        write.intern(b"db", b"app\x00cells").unwrap();
        write
            .put_record(b"db", 1, b"\"t1\"", br#"{"v":1}"#)
            .unwrap();
        write.set_meta_u64(b"db", meta::REVISION, 4).unwrap();
        write.set_meta_u64(b"db", meta::APPLIED_LOG, 12).unwrap();
        write
            .set_meta_u64(b"db", meta::HISTORY_INCARNATION, 2)
            .unwrap();
        write.commit().unwrap();
        let (meta, payload) = encode_snapshot(&store, b"db").unwrap();
        assert_eq!(meta.revision, 4);
        assert_eq!(meta.applied_log, 12);
        assert_eq!(meta.incarnation, 2);

        let other = temp_path("roundtrip-other");
        let store = GroupStore::create(&other).unwrap();
        apply_snapshot(&store, &meta, &payload).unwrap();
        let read = store.begin_read().unwrap();
        assert_eq!(read.meta_u64(b"db", meta::REVISION).unwrap(), 4);
        assert_eq!(read.meta_u64(b"db", meta::APPLIED_LOG).unwrap(), 12);
        let record = read.get_record(b"db", 1, b"\"t1\"").unwrap().unwrap();
        assert_eq!(record, br#"{"v":1}"#.to_vec());
        drop(read);
        drop(store);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&other);
    }

    #[test]
    fn only_offline_upgrade_accepts_the_unstamped_backup() {
        let dir = tempfile::tempdir().unwrap();
        let source = GroupStore::create(dir.path().join("source")).unwrap();
        let write = source.begin_write().unwrap();
        write
            .put_record(b"db", 1, b"k", br#"{"$serde_json::private::RawValue":1}"#)
            .unwrap();
        write.commit().unwrap();
        let (meta, mut image) = encode_snapshot(&source, b"db").unwrap();
        let dest = GroupStore::create(dir.path().join("dest")).unwrap();
        assert!(restore_unstamped_snapshot(&dest, &meta, &image[..]).is_err());
        image[0] = 1;
        assert!(apply_snapshot(&dest, &meta, &image).is_err());
        let imported = restore_unstamped_snapshot(&dest, &meta, &image[..]);
        if !CAN_IMPORT_UNSTAMPED {
            assert!(imported.is_err());
            assert!(
                dest.begin_read()
                    .unwrap()
                    .get_record(b"db", 1, b"k")
                    .unwrap()
                    .is_none()
            );
            return;
        }
        imported.unwrap();
        let read = dest.begin_read().unwrap();
        assert_eq!(
            read.get_record(b"db", 1, b"k").unwrap().unwrap(),
            br#"{"$serde_json::private::RawValue":1}"#
        );
    }

    #[test]
    fn encoding_writes_borrowed_rows_in_the_original_format() {
        let path = temp_path("stream");
        let store = GroupStore::create(&path).unwrap();
        let write = store.begin_write().unwrap();
        for db in [b"db", b"dc"] {
            for id in 0..4 {
                write.put_record(db, 1, &[id], &[id; 32]).unwrap();
            }
        }
        write.commit().unwrap();
        let read = store.begin_read().unwrap();
        let mut expected = vec![SNAPSHOT_TAG];
        push_sized(&mut expected, b"db").unwrap();
        for _ in 0..3 {
            push_u64(&mut expected, 0);
        }
        push_count(&mut expected, SnapshotTable::ALL.len()).unwrap();
        for table in SnapshotTable::ALL {
            expected.push(table.tag());
            let rows = read.scan_db_raw(table, b"db").unwrap();
            push_count(&mut expected, rows.len()).unwrap();
            for (key, value) in rows {
                push_sized(&mut expected, &key).unwrap();
                push_sized(&mut expected, &value).unwrap();
            }
        }
        assert_eq!(
            read.scan_db_raw(SnapshotTable::Records, b"db")
                .unwrap()
                .len(),
            4
        );
        let snapshot = Snapshot::new(&read, b"db").unwrap();
        let mut actual = Vec::new();
        snapshot.write_to(&mut actual).unwrap();
        assert_eq!(actual, expected);
        // A sink that fills mid-view must fail the build.
        assert!(
            snapshot
                .write_to(&mut actual[..expected.len() - 1])
                .is_err()
        );
        drop(read);
        drop(store);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn late_stream_errors_roll_back_the_wipe_and_rows() {
        let path = temp_path("rollback");
        let store = GroupStore::create(&path).unwrap();
        let write = store.begin_write().unwrap();
        write.put_record(b"db", 1, b"k", b"new").unwrap();
        write.set_meta_u64(b"db", meta::REVISION, 3).unwrap();
        write.commit().unwrap();
        let (mut meta, mut payload) = encode_snapshot(&store, b"db").unwrap();
        let write = store.begin_write().unwrap();
        write.put_record(b"db", 1, b"k", b"old").unwrap();
        write.set_meta_u64(b"db", meta::REVISION, 2).unwrap();
        write.commit().unwrap();
        let check = |meta: &SnapshotMeta, bytes: &[u8]| {
            assert!(apply_snapshot_from(&store, meta, bytes).is_err());
            let read = store.begin_read().unwrap();
            assert_eq!(read.meta_u64(b"db", meta::REVISION).unwrap(), 2);
            assert_eq!(read.get_record(b"db", 1, b"k").unwrap().unwrap(), b"old");
        };
        check(&meta, &payload[..payload.len() - 1]);
        check(&meta, &[payload.as_slice(), b"!"].concat());
        // Change both copies of the header, leaving the meta row behind.
        meta.revision += 1;
        let offset = 1 + crate::storage::keys::encode_db(&meta.db).unwrap().len();
        payload[offset..offset + 8].copy_from_slice(&meta.revision.to_be_bytes());
        check(&meta, &payload);
        drop(store);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn duplicate_or_missing_tables_cannot_wipe_a_database() {
        let dir = tempfile::tempdir().unwrap();
        let store = GroupStore::create(dir.path().join("tables.redb")).unwrap();
        let db = b"db";
        let (meta, mut payload) = encode_snapshot(&store, db).unwrap();
        let write = store.begin_write().unwrap();
        write.put_record(db, 1, b"k", b"1").unwrap();
        write.commit().unwrap();

        // Each empty table has a one-byte tag and a four-byte count.
        let tables = payload.len() - 5 * SnapshotTable::ALL.len();
        payload[tables + 5 * SnapshotTable::Records.slot()] = SnapshotTable::Receipts.tag();
        assert!(apply_snapshot(&store, &meta, &payload).is_err());
        payload.truncate(tables - 4);
        push_count(&mut payload, 0).unwrap();
        assert!(apply_snapshot(&store, &meta, &payload).is_err());
        let read = store.begin_read().unwrap();
        assert_eq!(read.get_record(db, 1, b"k").unwrap().unwrap(), b"1");
    }

    #[test]
    fn installs_reject_rows_of_other_databases() {
        let path = temp_path("foreign");
        let store = GroupStore::create(&path).unwrap();
        let write = store.begin_write().unwrap();
        write
            .put_record(b"b", 1, b"\"k\"", br#"{"owner":"b"}"#)
            .unwrap();
        write.commit().unwrap();
        // A payload for database `a` smuggling a record of database `b`.
        let foreign = crate::storage::keys::encode_record_key(b"b", 1, b"\"k\"").unwrap();
        let mut payload = vec![SNAPSHOT_TAG];
        push_sized(&mut payload, b"a").unwrap();
        for value in [0u64, 0, 0] {
            push_u64(&mut payload, value);
        }
        push_count(&mut payload, 1).unwrap();
        payload.push(SnapshotTable::Records.tag());
        push_count(&mut payload, 1).unwrap();
        push_sized(&mut payload, &foreign).unwrap();
        push_sized(
            &mut payload,
            &crate::storage::codec::pack_value(br#"{"owner":"a"}"#),
        )
        .unwrap();
        let meta = SnapshotMeta {
            db: b"a".to_vec(),
            revision: 0,
            applied_log: 0,
            incarnation: 0,
        };
        let error = apply_snapshot(&store, &meta, &payload).unwrap_err();
        assert!(
            error.to_string().contains("outside its database"),
            "{error}"
        );
        let read = store.begin_read().unwrap();
        assert_eq!(
            read.get_record(b"b", 1, b"\"k\"").unwrap().unwrap(),
            br#"{"owner":"b"}"#.to_vec()
        );
        drop(read);
        drop(store);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn installs_fence_old_snapshots() {
        let path = temp_path("fence");
        let store = GroupStore::create(&path).unwrap();
        // A snapshot taken at 12 cannot install over local 20.
        let write = store.begin_write().unwrap();
        write.set_meta_u64(b"db", meta::APPLIED_LOG, 12).unwrap();
        write.commit().unwrap();
        let (meta, payload) = encode_snapshot(&store, b"db").unwrap();
        assert_eq!(meta.applied_log, 12);
        let write = store.begin_write().unwrap();
        write.set_meta_u64(b"db", meta::APPLIED_LOG, 20).unwrap();
        write.commit().unwrap();
        let error = apply_snapshot(&store, &meta, &payload).unwrap_err();
        assert!(error.to_string().contains("is behind local"), "{error}");
        drop(store);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn installs_force_new_incarnations() {
        let fresh = temp_path("incarnation-fresh");
        let store = GroupStore::create(&fresh).unwrap();
        let write = store.begin_write().unwrap();
        write.set_meta_u64(b"db", meta::APPLIED_LOG, 5).unwrap();
        write
            .set_meta_u64(b"db", meta::HISTORY_INCARNATION, 7)
            .unwrap();
        write.commit().unwrap();
        let (meta, payload) = encode_snapshot(&store, b"db").unwrap();
        drop(store);
        // Local history is ahead but belongs to another incarnation: a
        // restored history invalidates every local position.
        let path = temp_path("incarnation-local");
        let store = GroupStore::create(&path).unwrap();
        let write = store.begin_write().unwrap();
        write.set_meta_u64(b"db", meta::APPLIED_LOG, 20).unwrap();
        write
            .set_meta_u64(b"db", meta::HISTORY_INCARNATION, 2)
            .unwrap();
        write.commit().unwrap();
        apply_snapshot(&store, &meta, &payload).unwrap();
        let read = store.begin_read().unwrap();
        assert_eq!(read.meta_u64(b"db", meta::APPLIED_LOG).unwrap(), 5);
        assert_eq!(read.meta_u64(b"db", meta::HISTORY_INCARNATION).unwrap(), 7);
        drop(read);
        drop(store);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&fresh);
    }
}
