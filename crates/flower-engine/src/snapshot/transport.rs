//! Binary device sync. Log entries use native CBOR byte strings and a
//! checksummed Zstandard frame. A separate snapshot body keeps Parquet
//! frames intact without ever constructing a JSON representation.

use super::SnapshotMeta;
use flower_protocol::SyncBatch;
use std::io::{self, BufReader, BufWriter, Read, Write};

mod columns;
pub mod frames;

pub const MIME: &str = "application/vnd.flower.sync.v2";
const BATCH: &[u8] = b"FLSYNC02";
const IMAGE: &[u8] = b"FLDSNP02";
const LEVEL: i32 = 1;
const MAX_WINDOW_LOG: u32 = 23;

fn invalid(message: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

fn encoder(out: Vec<u8>) -> io::Result<BufWriter<zstd::Encoder<'static, Vec<u8>>>> {
    let mut enc = zstd::Encoder::new(out, LEVEL)?;
    enc.include_checksum(true)?;
    Ok(BufWriter::new(enc))
}

fn finish(out: BufWriter<zstd::Encoder<'static, Vec<u8>>>) -> io::Result<Vec<u8>> {
    out.into_inner().map_err(|e| e.into_error())?.finish()
}

fn decoder(bytes: &[u8]) -> io::Result<BufReader<zstd::Decoder<'static, &[u8]>>> {
    let mut decoder = zstd::Decoder::with_buffer(bytes)?.single_frame();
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
    let mut input = decoder(
        bytes
            .strip_prefix(BATCH)
            .ok_or_else(|| invalid("unknown sync format"))?,
    )?;
    let mut batch: SyncBatch<W> = ciborium::from_reader(&mut input).map_err(invalid)?;
    if input.read(&mut [0])? != 0 {
        return Err(invalid("trailing sync metadata"));
    }
    let remaining = input.into_inner().finish().len();
    if let Some(snapshot) = &mut batch.snapshot {
        if remaining == 0 {
            return Err(invalid("missing sync snapshot"));
        }
        bytes.drain(..bytes.len() - remaining);
        snapshot.bytes = bytes;
    } else if remaining != 0 {
        return Err(invalid("unexpected sync snapshot"));
    }
    Ok(batch)
}

/// The device header omits Raft membership. Payload framing is shared.
pub fn image(
    index: u64,
    views: &[SnapshotMeta],
    write: impl FnOnce(&mut dyn Write) -> io::Result<()>,
) -> io::Result<Vec<u8>> {
    let mut out = encoder(Vec::new())?;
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
    mut consume: impl FnMut(&SnapshotMeta, &mut dyn Read) -> Result<(), E>,
) -> Result<Vec<SnapshotMeta>, E> {
    let mut input = decoder(bytes)?;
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
    for view in &views {
        let mut payload = frames::Payload::new(&mut input);
        consume(view, &mut payload)?;
        if payload.read(&mut [0])? != 0 {
            return Err(invalid("unconsumed device payload").into());
        }
    }
    if input.read(&mut [0])? != 0 || !input.into_inner().finish().is_empty() {
        return Err(invalid("trailing device snapshot data").into());
    }
    Ok(views)
}
