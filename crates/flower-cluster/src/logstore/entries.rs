//! The local entry format is independent of the Raft wire and archives.
//! Each index is independently seekable. CBOR supports tagged commands
//! and named fields, including fields omitted by earlier releases.

use redb::ReadableDatabase;
use std::io::{self, BufReader, BufWriter, Read};

use super::{
    CONTRACT_KEY, Entry, EntryPayload, LOG, LogStore, META, NodeId, ReadableTable, StorageIOError,
    TypeConfig, read_logs, write_logs,
};

const MAGIC: &[u8] = b"FLRL\x01";
const FORMAT: &str = "-log1";
const PROGRESS: &[u8] = b"log-migration";
const PAGE_BYTES: usize = 4 << 20;
const PAGE_ROWS: usize = 1024;
const MAX_WINDOW_LOG: u32 = 23;

fn invalid(message: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

fn proposed(entry: &Entry<TypeConfig>) -> u64 {
    match &entry.payload {
        EntryPayload::Normal(write) => write.proposed_ms(),
        _ => 0,
    }
}

pub(super) fn encode(entry: &Entry<TypeConfig>, compact: bool) -> io::Result<Vec<u8>> {
    if !compact {
        return serde_json::to_vec(entry).map_err(invalid);
    }
    let mut buffer = MAGIC.to_vec();
    // Metrics can read the oldest retained timestamp without inflating a
    // large deployment or patch on each scrape.
    buffer.extend_from_slice(&proposed(entry).to_be_bytes());
    let mut frame = zstd::stream::Encoder::new(buffer, 1)?;
    frame.include_checksum(true)?;
    let mut writer = BufWriter::new(frame);
    ciborium::into_writer(entry, &mut writer).map_err(invalid)?;
    writer.into_inner().map_err(|e| e.into_error())?.finish()
}

fn header(bytes: &[u8]) -> io::Result<(u64, &[u8])> {
    let (stamp, frame) = bytes
        .split_at_checked(8)
        .ok_or_else(|| invalid("short log header"))?;
    Ok((
        u64::from_be_bytes(stamp.try_into().map_err(invalid)?),
        frame,
    ))
}

pub(super) fn decode(bytes: &[u8]) -> io::Result<Entry<TypeConfig>> {
    let Some(body) = bytes.strip_prefix(MAGIC) else {
        return serde_json::from_slice(bytes).map_err(invalid);
    };
    let (stamp, frame) = header(body)?;
    let mut decoder = zstd::stream::Decoder::with_buffer(frame)?.single_frame();
    decoder.window_log_max(MAX_WINDOW_LOG)?;
    let mut reader = BufReader::new(decoder);
    let entry = ciborium::from_reader(&mut reader).map_err(invalid)?;
    // Read through the checksum and reject trailing data inside or after the frame.
    if reader.read(&mut [0])? != 0
        || !reader.into_inner().finish().is_empty()
        || proposed(&entry) != stamp
    {
        return Err(invalid("invalid log entry framing or timestamp"));
    }
    Ok(entry)
}

pub(super) fn matches_contract(stored: &str, contract: &str) -> bool {
    stored.strip_suffix(FORMAT) == Some(contract)
}

impl LogStore {
    /// Proposal time of the first timestamped retained entry, including
    /// entries held for backup. A legacy log has no timestamp headers.
    pub fn oldest_proposed_ms(&self) -> Result<Option<u64>, StorageIOError<NodeId>> {
        let read = self.inner.db.begin_read().map_err(read_logs)?;
        let log = read.open_table(LOG).map_err(read_logs)?;
        for row in log.iter().map_err(read_logs)? {
            let (_, bytes) = row.map_err(read_logs)?;
            let Some(body) = bytes.value().strip_prefix(MAGIC) else {
                return Ok(None);
            };
            let (stamp, _) = header(body).map_err(read_logs)?;
            if stamp != 0 {
                return Ok(Some(stamp));
            }
        }
        Ok(None)
    }

    pub(super) fn migrate_entries(
        &self,
        contract: &str,
        compact: bool,
    ) -> Result<(), StorageIOError<NodeId>> {
        while !self.rewrite_log_page(contract, compact)? {}
        Ok(())
    }

    // Only during startup. The format fence stays up for the entire
    // rewrite in either direction. A change of direction restarts the scan.
    fn rewrite_log_page(
        &self,
        contract: &str,
        compact: bool,
    ) -> Result<bool, StorageIOError<NodeId>> {
        let write = self.inner.db.begin_write().map_err(write_logs)?;
        let tagged = format!("{contract}{FORMAT}");
        let done = {
            let mut meta = write.open_table(META).map_err(write_logs)?;
            let previous = meta
                .get(PROGRESS)
                .map_err(read_logs)?
                .map(|row| row.value().to_vec());
            let current = meta
                .get(CONTRACT_KEY)
                .map_err(read_logs)?
                .ok_or_else(|| read_logs(invalid("unclaimed log")))?;
            if current.value() != contract.as_bytes() && current.value() != tagged.as_bytes() {
                return Err(read_logs(invalid("incompatible log")));
            }
            if previous.is_none() && (current.value() == tagged.as_bytes()) == compact {
                return Ok(true);
            }
            drop(current);
            let mut start = Vec::new();
            if let Some((direction, key)) = previous.as_deref().and_then(|v| v.split_first())
                && *direction == u8::from(compact)
            {
                start.extend_from_slice(key);
                start.push(0);
            }
            let mut log = write.open_table(LOG).map_err(write_logs)?;
            let mut rows = Vec::new();
            let mut bytes = 0;
            for row in log.range(start.as_slice()..).map_err(read_logs)? {
                let (key, value) = row.map_err(read_logs)?;
                let value = value.value();
                let replacement = if value.starts_with(MAGIC) == compact {
                    None
                } else {
                    let entry = decode(value).map_err(read_logs)?;
                    if entry.log_id.index.to_be_bytes() != key.value() {
                        return Err(read_logs(invalid("log index mismatch")));
                    }
                    Some(encode(&entry, compact).map_err(write_logs)?)
                };
                bytes += value.len() + replacement.as_ref().map_or(0, Vec::len);
                rows.push((key.value().to_vec(), replacement));
                if bytes >= PAGE_BYTES || rows.len() == PAGE_ROWS {
                    break;
                }
            }
            if let Some((last, _)) = rows.last() {
                let mut progress = vec![u8::from(compact)];
                progress.extend_from_slice(last);
                meta.insert(PROGRESS, progress.as_slice())
                    .map_err(write_logs)?;
                meta.insert(CONTRACT_KEY, tagged.as_bytes())
                    .map_err(write_logs)?;
                for (key, replacement) in rows {
                    if let Some(value) = replacement {
                        log.insert(key.as_slice(), value.as_slice())
                            .map_err(write_logs)?;
                    }
                }
                false
            } else {
                meta.remove(PROGRESS).map_err(write_logs)?;
                let target = if compact { tagged.as_str() } else { contract };
                meta.insert(CONTRACT_KEY, target.as_bytes())
                    .map_err(write_logs)?;
                true
            }
        };
        write.commit().map_err(write_logs)?;
        Ok(done)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ClusterWrite;
    use flower_engine::{
        batch::{BatchItem, Head},
        catalog::CatalogChange,
    };
    use openraft::{CommittedLeaderId, LogId};

    fn sample(index: u64) -> Entry<TypeConfig> {
        Entry {
            log_id: LogId::new(CommittedLeaderId::new(4, 2), index),
            payload: EntryPayload::Normal(ClusterWrite::Batch {
                items: vec![
                    BatchItem::Patch {
                        db: b"app".to_vec(),
                        patch: (0..=255).cycle().take(1024).collect(),
                    },
                    BatchItem::Catalog {
                        change: CatalogChange::Resize {
                            groups: vec!["east".into()],
                            op: "move".into(),
                        },
                    },
                ],
                follows: Head::Entry(index - 1),
                writer: u64::MAX,
                seq: index,
                proposed_ms: index + 10_000,
            }),
        }
    }

    #[test]
    fn compressed_cbor_preserves_binary_payloads_and_rejects_bad_frames() {
        let entry = sample(10);
        let legacy = encode(&entry, false).unwrap();
        let compact = encode(&entry, true).unwrap();
        assert_eq!(decode(&legacy).unwrap(), entry);
        assert_eq!(decode(&compact).unwrap(), entry);
        assert!(compact.len() * 3 < legacy.len());
        let (_, frame) = header(compact.strip_prefix(MAGIC).unwrap()).unwrap();
        let plain = zstd::decode_all(frame).unwrap();
        assert!(plain.windows(256).any(|w| w.iter().copied().eq(0..=255)));
        let mut bad = compact.clone();
        bad[MAGIC.len()] ^= 1;
        assert!(decode(&bad).is_err());
        assert!(decode(&compact[..compact.len() - 1]).is_err());
        let mut bad = compact.clone();
        bad.push(0);
        assert!(decode(&bad).is_err());
        let mut bad = compact;
        *bad.last_mut().unwrap() ^= 1;
        assert!(decode(&bad).is_err());
    }

    #[test]
    fn restart_migrates_retained_entries_with_a_reversible_fence() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("raft.redb");
        let store = LogStore::open(&path).unwrap();
        let write = store.inner.db.begin_write().unwrap();
        write
            .open_table(META)
            .unwrap()
            .insert(CONTRACT_KEY, b"test".as_slice())
            .unwrap();
        let expected: Vec<_> = (1..=PAGE_ROWS as u64 + 2).map(sample).collect();
        {
            let mut log = write.open_table(LOG).unwrap();
            for entry in &expected {
                let key = entry.log_id.index.to_be_bytes();
                log.insert(key.as_slice(), encode(entry, false).unwrap().as_slice())
                    .unwrap();
            }
        }
        write.commit().unwrap();
        assert!(!store.rewrite_log_page("test", true).unwrap());
        drop(store);
        let store = LogStore::open(&path).unwrap();
        assert!(store.claim_contract("unknown").unwrap().is_err());
        store.claim_contract("test").unwrap().unwrap();
        assert_eq!(store.oldest_proposed_ms().unwrap(), Some(10_001));
        assert_eq!(store.read_retained(1, u64::MAX).unwrap(), expected);
        assert_eq!(
            store.last_log_id().unwrap(),
            expected.last().map(|e| e.log_id)
        );
        assert!(!store.rewrite_log_page("test", false).unwrap());
        store.migrate_entries("test", true).unwrap();
        assert_eq!(store.read_entries(1, u64::MAX).unwrap(), expected);
        store.migrate_entries("test", false).unwrap();
        let read = store.inner.db.begin_read().unwrap();
        assert_eq!(
            read.open_table(META)
                .unwrap()
                .get(CONTRACT_KEY)
                .unwrap()
                .unwrap()
                .value(),
            b"test"
        );
        assert_eq!(store.oldest_proposed_ms().unwrap(), None);
        for (row, entry) in read.open_table(LOG).unwrap().iter().unwrap().zip(expected) {
            assert_eq!(row.unwrap().1.value(), serde_json::to_vec(&entry).unwrap());
        }
    }
}
