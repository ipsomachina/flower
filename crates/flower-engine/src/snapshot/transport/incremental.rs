//! Validate before applying, including when a small compressed response
//! expands to a large batch. The replay source must remain private and
//! unchanged between passes (a received Vec or an anonymous file).

use super::{batch_decoder, check_end, invalid, read_batch_prefix};
use ciborium_ll::Header;
use flower_protocol::{SyncBatch, SyncEntry};
use serde::de::{Deserialize, DeserializeOwned, Deserializer, IgnoredAny};
use std::io::{self, BufRead, Read, Seek};
use std::marker::PhantomData;

pub enum Batch<W> {
    Buffered(SyncBatch<W>),
    Replay(SyncBatch<Checked<W>>),
}

/// Keep the index for normal SyncBatch::validate, but drop each write
/// immediately after decoding it under exactly the same schema as replay.
pub struct Checked<W>(PhantomData<W>);

impl<'de, W: Deserialize<'de>> Deserialize<'de> for Checked<W> {
    fn deserialize<D: Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        W::deserialize(input)?;
        Ok(Self(PhantomData))
    }
}

/// Read from offset zero. Short prefixes need one pass. Budget the
/// decompressed CBOR, independently of the size of the snapshot following
/// it. An exhausted budget is the only reason to retry a failed decode.
pub fn read<W: DeserializeOwned>(
    reader: &mut (impl BufRead + Seek),
    budget: u64,
) -> io::Result<Batch<W>> {
    let mut input = batch_decoder(&mut *reader)?;
    let mut limited = input.by_ref().take(budget);
    match ciborium::from_reader(&mut limited) {
        Ok(batch) => {
            check_end(input, &batch)?;
            Ok(Batch::Buffered(batch))
        }
        Err(_) if limited.limit() == 0 => {
            drop(input);
            reader.rewind()?;
            Ok(Batch::Replay(read_batch_prefix(reader)?))
        }
        Err(e) => Err(invalid(e)),
    }
}

/// Validate a large prefix while copying just the decoded CBOR to a
/// private replay cache. The caller may stop caching at any point.
pub fn read_recording<W: DeserializeOwned>(
    reader: &mut impl BufRead,
    record: impl FnMut(&[u8]),
) -> io::Result<SyncBatch<Checked<W>>> {
    struct Recording<R, F>(R, F);
    impl<R: Read, F: FnMut(&[u8])> Read for Recording<R, F> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let n = self.0.read(buf)?;
            (self.1)(&buf[..n]);
            Ok(n)
        }
    }

    let mut input = batch_decoder(reader)?;
    let recording = Recording(&mut input, record);
    let mut buffered = io::BufReader::with_capacity(128 << 10, recording);
    let batch = ciborium::from_reader(&mut buffered).map_err(invalid)?;
    if !buffered.buffer().is_empty() {
        return Err(invalid("trailing sync metadata"));
    }
    check_end(input, &batch)?;
    Ok(batch)
}

// Ciborium's high-level reader consumes an entire value. Open just the
// two containers around the entries, then use its normal typed decoder
// for each element. The first pass has already checked the complete map,
// including unknown fields, ordering of fields, and indefinite lengths.
fn container(reader: &mut impl Read) -> io::Result<Header> {
    let mut decoder = ciborium_ll::Decoder::from(reader);
    loop {
        match decoder.pull() {
            Ok(Header::Tag(_)) => continue,
            Ok(header) => return Ok(header),
            Err(ciborium_ll::Error::Io(e)) => return Err(e),
            Err(ciborium_ll::Error::Syntax(_)) => return Err(invalid("invalid sync container")),
        }
    }
}

#[derive(serde::Deserialize)]
#[serde(field_identifier, rename_all = "lowercase")]
enum Field {
    Entries,
    #[serde(other)]
    Other,
}

/// Replay only the previously checked entries. The caller validates
/// coverage against the current device position before making any writes.
pub fn entries<'a, W: DeserializeOwned + 'a>(
    mut reader: impl BufRead + Seek + 'a,
    batch: &'a SyncBatch<Checked<W>>,
) -> io::Result<impl ExactSizeIterator<Item = io::Result<SyncEntry<W>>> + 'a> {
    reader.rewind()?;
    cached_entries(batch_decoder(reader)?, batch)
}

/// Replay the exact uncompressed CBOR observed by [`read_recording`].
pub fn cached_entries<'a, W: DeserializeOwned + 'a>(
    mut input: impl Read + 'a,
    batch: &'a SyncBatch<Checked<W>>,
) -> io::Result<impl ExactSizeIterator<Item = io::Result<SyncEntry<W>>> + 'a> {
    if !matches!(container(&mut input)?, Header::Map(_)) {
        return Err(invalid("expected sync batch"));
    }
    while let Field::Other = ciborium::from_reader(&mut input).map_err(invalid)? {
        ciborium::from_reader::<IgnoredAny, _>(&mut input).map_err(invalid)?;
    }
    match container(&mut input)? {
        Header::Array(None) => {}
        Header::Array(Some(n)) if n == batch.entries.len() => {}
        _ => return Err(invalid("sync entries changed during replay")),
    }
    Ok(batch.entries.iter().map(move |expected| {
        let entry: SyncEntry<W> = ciborium::from_reader(&mut input).map_err(invalid)?;
        if entry.index != expected.index {
            return Err(invalid("sync index changed during replay"));
        }
        Ok(entry)
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        batch::BatchItem,
        snapshot::transport::{BATCH, batch_prefix, encoder, finish},
    };
    use std::io::{BufReader, Cursor, Write};

    fn entries_batch() -> SyncBatch<BatchItem> {
        SyncBatch {
            since: 0,
            version: flower_protocol::SYNC_VERSION,
            entries: (1..=16)
                .map(|index| SyncEntry {
                    index,
                    write: BatchItem::Patch {
                        db: vec![1],
                        patch: vec![index as u8; 64 << 10],
                    },
                })
                .collect(),
            current: 20,
            snapshot: None,
            incarnation: 7,
        }
    }

    #[test]
    fn replay_budget_counts_expanded_bytes_and_preserves_every_entry() {
        let batch = entries_batch();
        let data = batch_prefix(&batch).unwrap();
        assert!(data.len() < 4096);
        for budget in [4096, 2 << 20] {
            let mut reader = BufReader::with_capacity(31, Cursor::new(&data));
            let got = match read::<BatchItem>(&mut reader, budget).unwrap() {
                Batch::Buffered(full) => {
                    assert_eq!(budget, 2 << 20);
                    full.entries
                }
                Batch::Replay(checked) => {
                    assert_eq!(budget, 4096);
                    checked.validate(0).unwrap();
                    assert_eq!(checked.current, 20);
                    assert_eq!(checked.incarnation, 7);
                    entries(reader, &checked)
                        .unwrap()
                        .collect::<io::Result<Vec<_>>>()
                        .unwrap()
                }
            };
            assert_eq!(got.len(), batch.entries.len());
            for (a, b) in got.iter().zip(&batch.entries) {
                assert_eq!(a.index, b.index);
                assert_eq!(a.write, b.write);
            }
        }
    }

    #[test]
    fn reordered_fields_and_indefinite_array_replay_the_same_schema() {
        let batch = entries_batch();
        let mut out = encoder(BATCH.to_vec()).unwrap();
        out.write_all(&[0xbf]).unwrap(); // indefinite map
        for (name, n) in [
            ("extra", 5),
            ("incarnation", 7),
            ("version", batch.version),
            ("current", 20),
            ("since", 0),
        ] {
            ciborium::into_writer(name, &mut out).unwrap();
            ciborium::into_writer(&n, &mut out).unwrap();
        }
        ciborium::into_writer("entries", &mut out).unwrap();
        out.write_all(&[0x9f]).unwrap();
        for entry in &batch.entries {
            ciborium::into_writer(entry, &mut out).unwrap();
        }
        out.write_all(&[0xff, 0xff]).unwrap();
        let mut reader = Cursor::new(finish(out).unwrap());
        let Batch::Replay(checked) = read::<BatchItem>(&mut reader, 4096).unwrap() else {
            panic!()
        };
        checked.validate(0).unwrap();
        let mut replay = entries(reader, &checked).unwrap();
        for entry in batch.entries {
            let got = replay.next().unwrap().unwrap();
            assert_eq!(got.write, entry.write);
        }
        assert!(replay.next().is_none());
    }
}
