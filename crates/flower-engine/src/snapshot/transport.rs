//! Binary device sync. Log entries use native CBOR byte strings and a
//! checksummed Zstandard frame. A separate snapshot body keeps Parquet
//! frames intact without ever constructing a JSON representation.

use super::SnapshotMeta;
use flower_protocol::SyncBatch;
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};

mod columns;
pub mod frames;
pub mod incremental;

pub const MIME: &str = "application/vnd.flower.sync.v2";
const BATCH: &[u8] = b"FLSYNC02";
const IMAGE: &[u8] = b"FLDSNP02";
const LEVEL: i32 = 1;
const MAX_WINDOW_LOG: u32 = 23;

fn invalid(message: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

fn encoder<W: Write>(out: W) -> io::Result<BufWriter<zstd::Encoder<'static, W>>> {
    let mut enc = zstd::Encoder::new(out, LEVEL)?;
    enc.include_checksum(true)?;
    Ok(BufWriter::new(enc))
}

fn finish<W: Write>(out: BufWriter<zstd::Encoder<'static, W>>) -> io::Result<W> {
    out.into_inner().map_err(|e| e.into_error())?.finish()
}

fn decoder<R: BufRead>(reader: R) -> io::Result<BufReader<zstd::Decoder<'static, R>>> {
    let mut decoder = zstd::Decoder::with_buffer(reader)?.single_frame();
    decoder.window_log_max(MAX_WINDOW_LOG)?;
    Ok(BufReader::new(decoder))
}

/// Encode the metadata and writes. The optional snapshot follows this
/// prefix directly, so the HTTP layer can send it without another copy.
pub fn batch_prefix<W: serde::Serialize>(batch: &SyncBatch<W>) -> io::Result<Vec<u8>> {
    let mut out = encoder(BATCH.to_vec())?;
    ciborium::into_writer(batch, &mut out).map_err(invalid)?;
    finish(out)
}

pub fn decode_batch<W: serde::de::DeserializeOwned>(
    mut bytes: Vec<u8>,
) -> io::Result<SyncBatch<W>> {
    let mut reader = bytes.as_slice();
    let mut batch = read_batch_prefix(&mut reader)?;
    if let Some(snapshot) = &mut batch.snapshot {
        let remaining = reader.len();
        bytes.drain(..bytes.len() - remaining);
        snapshot.bytes = bytes;
    }
    Ok(batch)
}

/// Decode one batch, leaving the optional image in the same buffered
/// reader, including any bytes already prefetched past the first frame.
/// The returned snapshot's bytes are empty.
pub fn read_batch_prefix<W: serde::de::DeserializeOwned>(
    reader: &mut impl BufRead,
) -> io::Result<SyncBatch<W>> {
    let mut input = batch_decoder(&mut *reader)?;
    let batch = ciborium::from_reader(&mut input).map_err(invalid)?;
    check_end(input, &batch)?;
    Ok(batch)
}

fn batch_decoder<R: BufRead>(mut reader: R) -> io::Result<BufReader<zstd::Decoder<'static, R>>> {
    let mut magic = [0; 8];
    reader.read_exact(&mut magic)?;
    if magic != BATCH {
        return Err(invalid("unknown sync format"));
    }
    decoder(reader)
}

fn check_end<W, R: BufRead>(
    mut input: BufReader<zstd::Decoder<'static, R>>,
    batch: &SyncBatch<W>,
) -> io::Result<()> {
    if input.read(&mut [0])? != 0 {
        return Err(invalid("trailing sync metadata"));
    }
    let mut reader = input.into_inner().finish();
    match (batch.snapshot.is_some(), reader.fill_buf()?.is_empty()) {
        (true, true) => return Err(invalid("missing sync snapshot")),
        (false, false) => return Err(invalid("unexpected sync snapshot")),
        _ => {}
    }
    Ok(())
}

/// The device header omits Raft membership. Payload framing is shared.
pub fn image(
    index: u64,
    views: &[SnapshotMeta],
    write: impl FnOnce(&mut dyn Write) -> io::Result<()>,
) -> io::Result<Vec<u8>> {
    image_to(Vec::new(), index, views, write)
}

/// Stream a device image into the caller's sink. A producer error
/// leaves the Zstandard frame incomplete.
pub fn image_to<W: Write>(
    sink: W,
    index: u64,
    views: &[SnapshotMeta],
    write: impl FnOnce(&mut dyn Write) -> io::Result<()>,
) -> io::Result<W> {
    let mut out = encoder(sink)?;
    out.write_all(IMAGE)?;
    ciborium::into_writer(&(index, views), &mut out).map_err(invalid)?;
    write(&mut out)?;
    finish(out)
}

/// Read and fence one database at a time. Always drain the checksum
/// before acknowledging the position or persisting an install journal.
pub fn visit<E: From<io::Error>>(
    bytes: &[u8],
    index: u64,
    consume: impl FnMut(&SnapshotMeta, &mut dyn Read) -> Result<(), E>,
) -> Result<Vec<SnapshotMeta>, E> {
    visit_from(bytes, index, consume)
}

/// Visit a device image from a bounded reader. Callers staging writes
/// must wait for success before committing any of them.
pub fn visit_from<E: From<io::Error>>(
    reader: impl BufRead,
    index: u64,
    mut consume: impl FnMut(&SnapshotMeta, &mut dyn Read) -> Result<(), E>,
) -> Result<Vec<SnapshotMeta>, E> {
    let mut input = decoder(reader)?;
    let mut magic = [0; 8];
    input.read_exact(&mut magic)?;
    if magic != IMAGE {
        return Err(invalid("unknown device snapshot").into());
    }
    let (actual, views): (u64, Vec<SnapshotMeta>) =
        ciborium::from_reader(&mut input).map_err(invalid)?;
    if actual != index {
        return Err(invalid("device snapshot position mismatch").into());
    }
    // The next delta starts after this cut. No database may already
    // contain writes from that delta, even if its own payload is valid.
    if views.iter().any(|view| view.applied_log > index) {
        return Err(invalid("database position exceeds device snapshot index").into());
    }
    for view in &views {
        let mut payload = frames::Payload::new(&mut input);
        consume(view, &mut payload)?;
        if payload.read(&mut [0])? != 0 {
            return Err(invalid("unconsumed device payload").into());
        }
    }
    if input.read(&mut [0])? != 0 || !input.into_inner().finish().fill_buf()?.is_empty() {
        return Err(invalid("trailing device snapshot data").into());
    }
    Ok(views)
}
