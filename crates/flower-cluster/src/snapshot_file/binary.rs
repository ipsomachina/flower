//! A single checksummed Zstandard stream containing a version tag, a
//! length-prefixed Postcard header and framed engine payloads.
//! Raft seeks and retries in the compressed file. Only a legacy sync
//! response or an explicit downgrade translates payload bytes to JSON.

use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::path::Path;

use flower_engine::snapshot::{Snapshot, SnapshotMeta};
use openraft::{BasicNode, LogId, StoredMembership};

use super::{
    FileHeader, FileWriter, NodeId, SYNC_SNAPSHOT_VERSION, SyncDbMeta, ViewsError, payload,
};

mod columns;
mod frames;

const MAGIC: &[u8; 8] = b"FLRSNP03";
const BINARY_V2: &[u8; 8] = b"FLRSNP02";
const LEVEL: i32 = 1;
const MAX_HEADER: usize = 64 << 20;
const BUFFER: usize = 128 << 10;
const MAX_WINDOW_LOG: u32 = 23;

fn invalid(message: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

impl From<&SnapshotMeta> for SyncDbMeta {
    fn from(meta: &SnapshotMeta) -> Self {
        Self {
            db: meta.db.clone(),
            revision: meta.revision,
            applied_log: meta.applied_log,
            incarnation: meta.incarnation,
        }
    }
}

pub(crate) enum BinaryWriter<W: Write> {
    Legacy(FileWriter<W>),
    Binary(BufWriter<zstd::Encoder<'static, W>>),
}

impl<W: Write> BinaryWriter<W> {
    pub(crate) fn begin(
        out: W,
        path: &Path,
        applied: Option<LogId<NodeId>>,
        membership: &StoredMembership<NodeId, BasicNode>,
        views: &[Snapshot<'_>],
    ) -> io::Result<Self> {
        if !super::compressed(path) {
            return Ok(Self::Legacy(FileWriter::begin(out, &applied, membership)?));
        }
        let header = FileHeader {
            version: SYNC_SNAPSHOT_VERSION,
            applied,
            membership: membership.clone(),
            dbs: views.iter().map(|view| view.meta().into()).collect(),
        };
        let bytes = postcard::to_stdvec(&header).map_err(invalid)?;
        if bytes.len() > MAX_HEADER {
            return Err(invalid("snapshot header too large"));
        }
        let mut encoder = zstd::Encoder::new(out, LEVEL)?;
        encoder.include_checksum(true)?;
        let mut writer = BufWriter::with_capacity(BUFFER, encoder);
        writer.write_all(MAGIC)?;
        writer.write_all(&(bytes.len() as u32).to_be_bytes())?;
        writer.write_all(&bytes)?;
        Ok(Self::Binary(writer))
    }

    pub(crate) fn snapshot(&mut self, view: &Snapshot<'_>) -> io::Result<()> {
        match self {
            Self::Legacy(writer) => writer.snapshot(view),
            Self::Binary(writer) => {
                let mut out = frames::Frames::new(writer, &view.meta().db);
                view.write_with_records(&mut out, |out, key, value| out.record(key, value))
                    .map_err(io::Error::other)?;
                out.finish()
            }
        }
    }

    pub(crate) fn finish(self) -> io::Result<W> {
        match self {
            Self::Legacy(writer) => writer.finish(),
            Self::Binary(writer) => writer.into_inner().map_err(|e| e.into_error())?.finish(),
        }
    }
}

/// Zstandard's first magic byte cannot begin a JSON object or whitespace.
pub(super) fn is_binary(reader: &mut impl BufRead) -> io::Result<bool> {
    Ok(reader.fill_buf()?.first() == Some(&0x28))
}

fn open(reader: impl BufRead) -> io::Result<(FileHeader, bool, impl Read)> {
    let mut decoder = zstd::Decoder::with_buffer(reader)?;
    decoder.window_log_max(MAX_WINDOW_LOG)?;
    let mut reader = BufReader::with_capacity(BUFFER, decoder);
    let mut magic = [0; MAGIC.len()];
    reader.read_exact(&mut magic)?;
    if &magic != MAGIC && &magic != BINARY_V2 {
        return Err(invalid("unknown binary snapshot version"));
    }
    let mut size = [0; 4];
    reader.read_exact(&mut size)?;
    let size = u32::from_be_bytes(size) as usize;
    if size > MAX_HEADER {
        return Err(invalid("snapshot header too large"));
    }
    let mut bytes = vec![0; size];
    reader.read_exact(&mut bytes)?;
    let (header, rest) = postcard::take_from_bytes::<FileHeader>(&bytes).map_err(invalid)?;
    if !rest.is_empty() || header.version != SYNC_SNAPSHOT_VERSION {
        return Err(invalid("invalid binary snapshot header"));
    }
    Ok((header, &magic == MAGIC, reader))
}

fn visit<E>(
    mut reader: impl Read,
    framed: bool,
    header: &FileHeader,
    mut consume: impl FnMut(&SyncDbMeta, &mut dyn Read) -> Result<(), E>,
) -> Result<(), ViewsError<E>> {
    for meta in &header.dbs {
        if framed {
            let mut payload = frames::Payload::new(&mut reader);
            consume(meta, &mut payload).map_err(ViewsError::Install)?;
            if payload.read(&mut [0]).map_err(decode)? != 0 {
                return Err(decode(invalid("unconsumed snapshot payload")));
            }
            continue;
        }
        let mut size = [0; 8];
        reader.read_exact(&mut size).map_err(decode)?;
        let mut payload = reader.by_ref().take(u64::from_be_bytes(size));
        consume(meta, &mut payload).map_err(ViewsError::Install)?;
        if payload.limit() != 0 {
            return Err(decode(invalid("short snapshot payload")));
        }
    }
    if reader.read(&mut [0]).map_err(decode)? != 0 {
        return Err(decode(invalid("trailing snapshot bytes")));
    }
    Ok(())
}

fn decode<E>(error: io::Error) -> ViewsError<E> {
    ViewsError::Decode(serde_json::Error::io(error))
}

fn as_io(error: ViewsError<io::Error>) -> io::Error {
    match error {
        ViewsError::Decode(error) => error.into(),
        ViewsError::Install(error) => error,
    }
}

pub(super) fn check(reader: impl BufRead) -> io::Result<FileHeader> {
    let (header, framed, reader) = open(reader)?;
    visit(reader, framed, &header, |_, payload| {
        io::copy(payload, &mut io::sink()).map(|_| ())
    })
    .map_err(as_io)?;
    Ok(header)
}

pub(crate) fn for_each_payload<E>(
    reader: impl Read,
    expected: &FileHeader,
    install: impl FnMut(&SyncDbMeta, &mut dyn Read) -> Result<(), E>,
) -> Result<(), ViewsError<E>> {
    let mut reader = BufReader::new(reader);
    if !is_binary(&mut reader).map_err(decode)? {
        return payload::for_each_payload(reader, expected, install);
    }
    let (header, framed, reader) = open(reader).map_err(decode)?;
    if header != *expected {
        return Err(decode(invalid("snapshot header changed")));
    }
    visit(reader, framed, &header, install)
}

pub(crate) fn to_sync_json(reader: impl Read, mut out: impl Write) -> io::Result<()> {
    let mut reader = BufReader::new(reader);
    if !is_binary(&mut reader)? {
        io::copy(&mut reader, &mut out)?;
        return Ok(());
    }
    let (header, framed, reader) = open(reader)?;
    let mut writer = FileWriter::begin(out, &header.applied, &header.membership)?;
    visit(reader, framed, &header, |meta, payload| {
        writer.payload(meta, |out| io::copy(payload, out).map(|_| ()))
    })
    .map_err(as_io)?;
    writer.finish()?;
    Ok(())
}
