//! One checksummed Zstandard stream containing a version tag, a
//! length-prefixed Postcard header and framed engine payloads.

use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};

use flower_engine::snapshot::{
    Snapshot,
    transport::{self, frames},
};
use openraft::{BasicNode, LogId, StoredMembership};

use super::{
    Checksum, Checksummed, FileHeader, NodeId, SYNC_SNAPSHOT_VERSION, SyncDbMeta, ViewsError,
};

const MAGIC: &[u8; 8] = b"FLRSNP03";
const LEVEL: i32 = 1;
const MAX_HEADER: usize = 64 << 20;
const BUFFER: usize = 128 << 10;
const MAX_WINDOW_LOG: u32 = 23;

fn invalid(message: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

pub(crate) struct BinaryWriter<W: Write>(BufWriter<zstd::Encoder<'static, W>>);

impl<W: Write> BinaryWriter<W> {
    pub(crate) fn begin(
        out: W,
        applied: Option<LogId<NodeId>>,
        membership: &StoredMembership<NodeId, BasicNode>,
        views: &[Snapshot<'_>],
    ) -> io::Result<Self> {
        let header = FileHeader {
            version: SYNC_SNAPSHOT_VERSION,
            applied,
            membership: membership.clone(),
            dbs: views.iter().map(|view| view.meta().clone()).collect(),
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
        Ok(Self(writer))
    }

    pub(crate) fn snapshot(&mut self, view: &Snapshot<'_>) -> io::Result<()> {
        let mut out = frames::Frames::new(&mut self.0, &view.meta().db);
        view.write_with_records(&mut out, |out, key, value| out.record(key, value))
            .map_err(io::Error::other)?;
        out.finish()
    }

    pub(crate) fn finish(self) -> io::Result<W> {
        self.0.into_inner().map_err(|e| e.into_error())?.finish()
    }
}

type Decoder<R> = BufReader<zstd::Decoder<'static, R>>;

pub(super) fn after_magic<R: BufRead>(reader: R) -> io::Result<Decoder<R>> {
    let mut decoder = zstd::Decoder::with_buffer(reader)?;
    decoder.window_log_max(MAX_WINDOW_LOG)?;
    let mut reader = BufReader::with_capacity(BUFFER, decoder);
    let mut magic = [0; MAGIC.len()];
    reader.read_exact(&mut magic)?;
    if &magic != MAGIC {
        return Err(invalid(
            "unsupported binary Raft snapshot, expected FLRSNP03",
        ));
    }
    Ok(reader)
}

fn open<R: BufRead>(reader: R) -> io::Result<(FileHeader, Decoder<R>)> {
    let mut reader = after_magic(reader)?;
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
    let index = header.applied.map_or(0, |id| id.index);
    if header.dbs.iter().any(|view| view.applied_log > index) {
        return Err(invalid("database position exceeds Raft snapshot index"));
    }
    Ok((header, reader))
}

fn visit<E>(
    mut reader: impl Read,
    header: &FileHeader,
    mut consume: impl FnMut(&SyncDbMeta, &mut dyn Read) -> Result<(), E>,
) -> Result<(), ViewsError<E>> {
    for meta in &header.dbs {
        let mut payload = frames::Payload::new(&mut reader);
        consume(meta, &mut payload).map_err(ViewsError::Install)?;
        if payload.read(&mut [0]).map_err(ViewsError::Decode)? != 0 {
            return Err(ViewsError::Decode(invalid("unconsumed snapshot payload")));
        }
    }
    if reader.read(&mut [0]).map_err(ViewsError::Decode)? != 0 {
        return Err(ViewsError::Decode(invalid("trailing snapshot bytes")));
    }
    Ok(())
}

pub(super) fn check(reader: impl BufRead) -> io::Result<FileHeader> {
    let (header, reader) = open(reader)?;
    visit(reader, &header, |_, payload| {
        io::copy(payload, &mut io::sink()).map(|_| ())
    })
    .map_err(|error| match error {
        ViewsError::Decode(error) | ViewsError::Install(error) => error,
    })?;
    Ok(header)
}

pub(crate) fn for_each_payload<E>(
    reader: impl Read,
    expected: &FileHeader,
    install: impl FnMut(&SyncDbMeta, &mut dyn Read) -> Result<(), E>,
) -> Result<(), ViewsError<E>> {
    let (header, reader) = open(BufReader::new(reader)).map_err(ViewsError::Decode)?;
    if header != *expected {
        return Err(ViewsError::Decode(invalid("snapshot header changed")));
    }
    visit(reader, &header, install)
}

/// Replace the Raft header with device metadata, preserving the Parquet frames.
pub(crate) fn device_image(
    file: std::fs::File,
    meta: &crate::logstore::RaftSnapshotMeta,
    sink: impl Write,
) -> io::Result<()> {
    let (header, mut body) = open(BufReader::new(Checksummed::new(file)))?;
    if header.applied != meta.last_log_id || header.membership != meta.last_membership {
        return Err(invalid("snapshot metadata disagrees with log"));
    }
    let index = header.applied.map_or(0, |id| id.index);
    transport::image_to(sink, index, &header.dbs, |out| {
        io::copy(&mut body, out)?;
        let source = body.into_inner().finish().into_inner();
        // Verify the source before finalizing a device frame a streaming
        // receiver could otherwise accept despite our late error.
        if Checksum::named_in(&meta.snapshot_id) != Some(source.checksum()) {
            return Err(invalid("invalid device snapshot checksum"));
        }
        Ok(())
    })?;
    Ok(())
}
