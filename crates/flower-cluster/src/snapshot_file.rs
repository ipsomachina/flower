//! Raft streams each snapshot as a checksummed Zstandard file. A follower
//! checks its header, database list and payloads before a second pass
//! installs the views. Both passes bound memory by the frame size.

use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll};

use openraft::{BasicNode, LogId, StoredMembership};
use tokio::io::{AsyncRead, AsyncSeek, AsyncWrite, AsyncWriteExt, ReadBuf};

use crate::sync::{SYNC_SNAPSHOT_VERSION, SyncDbMeta};
use crate::types::NodeId;

mod binary;
pub(crate) use binary::{BinaryWriter, device_image, for_each_payload};

/// An image file, the Raft snapshot data: OpenRaft reads one segment by
/// segment to send it, and writes a follower's arriving segments into
/// one, at their offsets.
#[derive(Debug)]
pub struct SnapshotFile {
    file: tokio::fs::File,
    path: ImagePath,
}

/// OpenRaft can discard a transfer without ever calling install. Keep a
/// part owned until it is renamed, including while its header is checked.
/// A file opened for reading belongs to the store that published it.
#[derive(Debug)]
pub(crate) enum ImagePath {
    Part(PathBuf),
    Borrowed(PathBuf),
}

impl std::ops::Deref for ImagePath {
    type Target = Path;

    fn deref(&self) -> &Path {
        match self {
            Self::Part(path) | Self::Borrowed(path) => path,
        }
    }
}

impl Drop for ImagePath {
    fn drop(&mut self) {
        if let Self::Part(path) = self {
            let _ = std::fs::remove_file(path);
        }
    }
}

impl SnapshotFile {
    /// Wrap an open file at `path`.
    pub(crate) fn new(file: std::fs::File, path: ImagePath) -> Self {
        SnapshotFile {
            file: tokio::fs::File::from_std(file),
            path,
        }
    }

    /// Open an image for reading from its start.
    pub fn open(path: &Path) -> io::Result<Self> {
        Ok(Self::new(
            std::fs::File::open(path)?,
            ImagePath::Borrowed(path.to_path_buf()),
        ))
    }

    /// Where the file is. An unfinished transfer owns its part and
    /// removes it when dropped. A reader leaves the published image alone.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Flush what was written and close the file; sealing the image
    /// syncs it.
    pub(crate) async fn close(mut self) -> io::Result<ImagePath> {
        self.file.flush().await?;
        Ok(self.path)
    }
}

impl AsyncRead for SnapshotFile {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.file).poll_read(cx, buf)
    }
}

impl AsyncWrite for SnapshotFile {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.file).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.file).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.file).poll_shutdown(cx)
    }
}

impl AsyncSeek for SnapshotFile {
    fn start_seek(mut self: Pin<&mut Self>, position: io::SeekFrom) -> io::Result<()> {
        Pin::new(&mut self.file).start_seek(position)
    }

    fn poll_complete(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        Pin::new(&mut self.file).poll_complete(cx)
    }
}

const IMAGE_SUFFIX: &str = ".zst.snapshot";
const PART_SUFFIX: &str = ".zst.part";

fn validate_image_name(name: &str) -> io::Result<()> {
    if name.ends_with(IMAGE_SUFFIX) && number(name).is_some() {
        return Ok(());
    }
    let message = if name
        .strip_suffix(".snapshot")
        .is_some_and(|stem| stem.parse::<u64>().is_ok())
    {
        format!(
            "unsupported JSON Raft snapshot {name:?}. Create a compact snapshot with a wire 10 build before upgrading"
        )
    } else {
        format!("recorded snapshot image {name:?} is not an image name")
    };
    Err(io::Error::new(io::ErrorKind::InvalidData, message))
}

/// Check the format at startup, before a stale snapshot can be served to a
/// peer. Installation and device sync verify the full file as they read it.
pub(crate) fn check_recorded_image(dir: &Path, name: &str, id: &str) -> io::Result<()> {
    validate_image_name(name)?;
    if Checksum::named_in(id).is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("snapshot {id} has no valid checksum"),
        ));
    }
    let file = std::fs::File::open(dir.join(name))?;
    binary::after_magic(io::BufReader::new(file))?;
    Ok(())
}

/// Images are named `<n>.zst.part` during a build or transfer and
/// `<n>.zst.snapshot` once sealed. Numbers are never reused within
/// a directory, so an open reader never aliases another image.
#[derive(Debug)]
pub(crate) struct Images {
    dir: PathBuf,
    next: AtomicU64,
    sync: AtomicBool,
}

impl Images {
    /// Collect abandoned parts for removal after ownership checks, plus
    /// superseded images, including wire 10's uncompressed files.
    pub(crate) fn open(dir: PathBuf, keep: Option<&str>) -> io::Result<(Self, Vec<PathBuf>)> {
        std::fs::create_dir_all(&dir)?;
        let mut next = 0;
        let mut obsolete = Vec::new();
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry.file_name();
            if let Some(name) = name.to_str()
                && let Some(index) = number(name)
            {
                next = next.max(index.saturating_add(1));
                if Some(name) != keep {
                    obsolete.push(entry.path());
                }
            }
        }
        Ok((
            Images {
                dir,
                next: AtomicU64::new(next),
                sync: AtomicBool::new(true),
            },
            obsolete,
        ))
    }

    /// Whether image files and their directory are synced.
    pub(crate) fn set_sync(&self, sync: bool) {
        self.sync.store(sync, Ordering::Release);
    }

    pub(crate) fn sync(&self) -> bool {
        self.sync.load(Ordering::Acquire)
    }

    /// A new part file, open for reading and writing.
    pub(crate) fn part(&self) -> io::Result<(ImagePath, std::fs::File)> {
        let number = self
            .next
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1))
            .map_err(|_| io::Error::other("snapshot image numbers exhausted"))?;
        let path = self.dir.join(format!("{number}{PART_SUFFIX}"));
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)?;
        Ok((ImagePath::Part(path), file))
    }

    /// A part file of this directory for `file`: `file` itself when it
    /// is one, else a copy (an image handed over from elsewhere).
    pub(crate) fn adopt(&self, file: ImagePath) -> io::Result<ImagePath> {
        if matches!(file, ImagePath::Part(_)) && file.parent() == Some(self.dir.as_path()) {
            return Ok(file);
        }
        let (path, mut part) = self.part()?;
        io::copy(&mut std::fs::File::open(&*file)?, &mut part)?;
        Ok(path)
    }

    /// Seal a complete part: sync it, rename it to its image name and
    /// sync the directory. Returns the image's file name.
    pub(crate) fn seal(&self, part: &Path) -> io::Result<String> {
        let name = part
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_suffix(PART_SUFFIX))
            .and_then(|stem| stem.parse::<u64>().ok())
            .ok_or_else(|| io::Error::other(format!("{} is not a part file", part.display())))?;
        let image = format!("{name}{IMAGE_SUFFIX}");
        if self.sync() {
            // Windows flushes only handles opened for writing.
            std::fs::OpenOptions::new()
                .write(true)
                .open(part)?
                .sync_all()?;
        }
        std::fs::rename(part, self.dir.join(&image))?;
        self.sync_dir()?;
        Ok(image)
    }

    /// The path of a recorded image, refusing names this directory
    /// never gives.
    pub(crate) fn path(&self, name: &str) -> io::Result<PathBuf> {
        validate_image_name(name)?;
        Ok(self.dir.join(name))
    }

    /// Sync every sealed image and the directory.
    pub(crate) fn sync_all(&self) -> io::Result<()> {
        for entry in std::fs::read_dir(&self.dir)? {
            let entry = entry?;
            let name = entry.file_name();
            if name
                .to_str()
                .is_some_and(|name| name.ends_with(IMAGE_SUFFIX) && number(name).is_some())
            {
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(entry.path())?
                    .sync_all()?;
            }
        }
        #[cfg(unix)]
        std::fs::File::open(&self.dir)?.sync_all()?;
        Ok(())
    }

    /// Make a rename in the directory durable. Windows has no directory
    /// handle to sync; its renames are metadata journaled by NTFS.
    fn sync_dir(&self) -> io::Result<()> {
        #[cfg(unix)]
        if self.sync() {
            std::fs::File::open(&self.dir)?.sync_all()?;
        }
        Ok(())
    }
}

/// The number of an image or part file name.
fn number(name: &str) -> Option<u64> {
    name.strip_suffix(IMAGE_SUFFIX)
        .or_else(|| name.strip_suffix(PART_SUFFIX))
        .or_else(|| name.strip_suffix(".snapshot"))
        .or_else(|| name.strip_suffix(".part"))?
        .parse()
        .ok()
}

/// FNV-1a over an image's bytes: corruption detection for images in
/// transit and at rest (the engine's snapshot chunks use the same), not
/// authentication, which the peer transport does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Checksum(u64);

impl Default for Checksum {
    fn default() -> Self {
        Checksum(0xcbf2_9ce4_8422_2325)
    }
}

impl Checksum {
    fn update(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 ^= u64::from(*byte);
            self.0 = self.0.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }

    /// A snapshot ID naming `prefix` and this checksum, which a receiver
    /// checks the image against ([`Checksum::named_in`]).
    pub fn id(&self, prefix: &str) -> String {
        format!("{prefix}-{:016x}", self.0)
    }

    /// The checksum a snapshot ID names, if it names one.
    pub fn named_in(id: &str) -> Option<Checksum> {
        let (_, hex) = id.rsplit_once('-')?;
        if hex.len() != 16 {
            return None;
        }
        u64::from_str_radix(hex, 16).ok().map(Checksum)
    }
}

/// A reader or writer that checksums what passes through it.
pub struct Checksummed<T> {
    inner: T,
    sum: Checksum,
}

impl<T> Checksummed<T> {
    /// Checksum what passes through `inner`.
    pub fn new(inner: T) -> Self {
        Checksummed {
            inner,
            sum: Checksum::default(),
        }
    }

    /// The checksum so far.
    pub fn checksum(&self) -> Checksum {
        self.sum
    }

    /// The wrapped reader or writer.
    pub fn into_inner(self) -> T {
        self.inner
    }
}

impl<W: Write> Write for Checksummed<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let written = self.inner.write(buf)?;
        self.sum.update(&buf[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl<R: Read> Read for Checksummed<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let read = self.inner.read(buf)?;
        self.sum.update(&buf[..read]);
        Ok(read)
    }
}

/// An image's header and database list, read without its payloads.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct FileHeader {
    /// Wire version.
    pub version: u32,
    /// Group applied log ID the views cover.
    pub applied: Option<LogId<NodeId>>,
    /// Last applied membership.
    pub membership: StoredMembership<NodeId, BasicNode>,
    /// Each view's fencing metadata, in file order.
    pub dbs: Vec<SyncDbMeta>,
}

/// Read and check an image's header: the whole file parses (a truncated
/// image or trailing bytes fail here) and its version is this build's.
pub fn read_header<R: Read>(reader: R) -> io::Result<FileHeader> {
    binary::check(io::BufReader::new(reader))
}

/// Why streaming an image's views stopped.
#[derive(Debug)]
pub enum ViewsError<E> {
    /// The image failed to decode.
    Decode(io::Error),
    /// The callback refused a view.
    Install(E),
}

#[cfg(test)]
mod tests {
    use super::*;
    use flower_engine::snapshot::{Snapshot, encode_snapshot_in};

    #[test]
    fn a_raft_snapshot_must_cover_all_database_positions() {
        use flower_engine::storage::{GroupStore, meta};
        let dir = tempfile::tempdir().unwrap();
        let store = GroupStore::create(dir.path().join("group.redb")).unwrap();
        let write = store.begin_write().unwrap();
        write.set_meta_u64(b"db", meta::APPLIED_LOG, 10).unwrap();
        write.commit().unwrap();
        let read = store.begin_read().unwrap();
        let views = [Snapshot::new(&read, b"db").unwrap()];
        for index in [9, 10] {
            let applied = LogId::new(openraft::CommittedLeaderId::new(1, 1), index);
            let mut writer = BinaryWriter::begin(
                Vec::new(),
                Some(applied),
                &StoredMembership::default(),
                &views,
            )
            .unwrap();
            writer.snapshot(&views[0]).unwrap();
            let binary = writer.finish().unwrap();
            assert_eq!(read_header(&*binary).is_ok(), index == 10);
        }
    }

    #[test]
    fn binary_images_stream_in_order_and_reject_bad_frames() {
        use flower_engine::storage::GroupStore;
        let dir = tempfile::tempdir().unwrap();
        let store = GroupStore::create(dir.path().join("group.redb")).unwrap();
        let write = store.begin_write().unwrap();
        write
            .set_meta(b"db", b"key", &vec![81; 1024 * 1024])
            .unwrap();
        write.commit().unwrap();
        let read = store.begin_read().unwrap();
        let views = [
            Snapshot::new(&read, b"db").unwrap(),
            Snapshot::new(&read, b"$cluster").unwrap(),
        ];
        let mut writer =
            BinaryWriter::begin(Vec::new(), None, &StoredMembership::default(), &views).unwrap();
        for view in &views {
            writer.snapshot(view).unwrap();
        }
        let binary = writer.finish().unwrap();
        let mut header = read_header(&*binary).unwrap();
        assert_eq!(header.dbs.len(), views.len());
        let mut expected = views.iter();
        for_each_payload(&*binary, &header, |meta, payload| {
            let view = expected.next().unwrap();
            assert_eq!(meta, view.meta());
            let mut actual = Vec::new();
            payload.read_to_end(&mut actual)?;
            assert_eq!(actual, encode_snapshot_in(&read, &meta.db).unwrap().1);
            Ok::<_, io::Error>(())
        })
        .unwrap();
        assert!(expected.next().is_none());
        let refused = for_each_payload(&*binary, &header, |_, _| Err("stop"));
        assert!(matches!(refused, Err(ViewsError::Install("stop"))));
        let json = serde_json::to_vec(&FileHeader {
            dbs: vec![],
            ..header.clone()
        })
        .unwrap();
        assert!(read_header(&*json).is_err());
        header.dbs[1].revision += 1;
        let result = for_each_payload(&*binary, &header, |_, _| Err("changed view"));
        assert!(matches!(result, Err(ViewsError::Decode(_))));
        assert!(read_header(&binary[..binary.len() - 1]).is_err());
        let mut raw = zstd::decode_all(&*binary).unwrap();
        raw.push(0);
        assert!(read_header(&*zstd::encode_all(&*raw, 1).unwrap()).is_err());
        raw.truncate(raw.len() - 2);
        assert!(read_header(&*zstd::encode_all(&*raw, 1).unwrap()).is_err());
        raw[0] ^= 1;
        assert!(read_header(&*zstd::encode_all(&*raw, 1).unwrap()).is_err());
    }
}
