//! Receive a sync response before taking the device lock. Small deltas
//! stay in memory. Larger downloads spill into an unnamed file that the
//! OS discards on close. It is never needed for crash recovery.

use std::fs::File;
use std::io::{self, BufRead, BufReader, Seek, Write};

use flower_engine::snapshot::transport::incremental::{self, Batch};

use tokio::io::{AsyncSeekExt, AsyncWriteExt, BufWriter};

use super::{FlowerError, SyncClient, WireWrite};
use crate::client::{before_timeout, open_stream, timeout_header};
use crate::transport::{ByteStream, next_chunk};

const MEMORY: usize = 512 << 10;
const BUFFER: usize = 128 << 10;

pub(super) enum Download {
    Memory(Vec<u8>),
    File(BufReader<File>, u64),
}

/// Cache only large, lightly compressed deltas. A full disk or a high
/// expansion ratio simply leaves the original download as the replay source.
pub(super) fn decode(
    reader: &mut (impl BufRead + Seek),
    size: u64,
) -> io::Result<(Batch<WireWrite>, Option<BufReader<File>>)> {
    if size <= MEMORY as u64 {
        return Ok((incremental::read(reader, MEMORY as u64)?, None));
    }
    let budget = size.saturating_mul(2).min(256 << 20);
    read_large(reader, tempfile::tempfile().ok(), budget)
}

fn read_large(
    reader: &mut impl BufRead,
    mut cache: Option<File>,
    mut remaining: u64,
) -> io::Result<(Batch<WireWrite>, Option<BufReader<File>>)> {
    let batch = incremental::read_recording(reader, |bytes| {
        if let Some(file) = &mut cache {
            if bytes.len() as u64 > remaining || file.write_all(bytes).is_err() {
                cache = None;
            } else {
                remaining -= bytes.len() as u64;
            }
        }
    })?;
    let replay = cache
        .filter(|_| !batch.entries.is_empty())
        .and_then(|mut file| {
            file.rewind().ok()?;
            Some(BufReader::with_capacity(BUFFER, file))
        });
    Ok((Batch::Replay(batch), replay))
}

impl SyncClient {
    pub(super) async fn download(&self, since: u64, limit: u64) -> Result<Download, FlowerError> {
        let mut path = format!("/v1/sync?since={since}&limit={limit}");
        if let Some(group) = &self.group {
            path.push_str("&group=");
            path.push_str(&crate::admin::encode_query(group));
        }
        let start = tokio::time::Instant::now();
        let stream = open_stream(
            self.transport.get_stream_with_headers(
                &path,
                self.credentials.as_ref(),
                &[timeout_header(self.timeout)],
            ),
            self.timeout,
            None,
            &mut None,
        )
        .await?;
        // Opening and downloading share one pull budget.
        let remaining = self.timeout.saturating_sub(start.elapsed());
        before_timeout(remaining, receive(stream)).await?
    }
}

fn file_error(error: std::io::Error) -> FlowerError {
    FlowerError::Engine(format!("temporary sync file: {error}"))
}

async fn receive(mut stream: ByteStream) -> Result<Download, FlowerError> {
    // A buffered transport already owns the whole response. Move its
    // single chunk straight into the reader without another allocation.
    let mut bytes = next_chunk(&mut stream)
        .await
        .transpose()?
        .ok_or_else(|| FlowerError::Decode("empty sync response".into()))?;
    while let Some(chunk) = next_chunk(&mut stream).await {
        let chunk = chunk?;
        if bytes.len().saturating_add(chunk.len()) <= MEMORY {
            bytes.extend_from_slice(&chunk);
            continue;
        }
        let file = tokio::task::spawn_blocking(tempfile::tempfile)
            .await
            .map_err(|e| FlowerError::Engine(e.to_string()))?
            .map_err(file_error)?;
        let mut writer = BufWriter::with_capacity(BUFFER, tokio::fs::File::from_std(file));
        let mut size = bytes.len() as u64 + chunk.len() as u64;
        writer.write_all(&bytes).await.map_err(file_error)?;
        drop(bytes);
        writer.write_all(&chunk).await.map_err(file_error)?;
        drop(chunk);
        while let Some(chunk) = next_chunk(&mut stream).await {
            let chunk = chunk?;
            size += chunk.len() as u64;
            writer.write_all(&chunk).await.map_err(file_error)?;
        }
        writer.flush().await.map_err(file_error)?;
        let mut file = writer.into_inner();
        file.rewind().await.map_err(file_error)?;
        return Ok(Download::File(
            BufReader::with_capacity(BUFFER, file.into_std().await),
            size,
        ));
    }
    Ok(Download::Memory(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use flower_engine::snapshot::transport;
    use flower_protocol::{SyncBatch, SyncSnapshot};
    use futures_util::{StreamExt, stream};
    use std::io::Write;

    #[tokio::test]
    async fn empty_response_does_not_poll_past_the_end() {
        // unfold panics if polled again after returning None.
        let empty = stream::unfold((), |_| async { None });
        assert!(matches!(
            receive(empty.boxed()).await,
            Err(FlowerError::Decode(_))
        ));
        let empty_chunks = stream::iter([Ok(vec![]), Ok(vec![])]);
        assert!(matches!(
            receive(empty_chunks.boxed()).await,
            Err(FlowerError::Decode(_))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn empty_chunks_cannot_hold_the_download_past_its_deadline() {
        use std::time::Duration;

        let chunks = stream::iter([Ok(vec![1]), Ok(vec![]), Ok(vec![]), Ok(vec![2])]);
        let timeout = Duration::from_secs(1);
        let mut download = std::pin::pin!(tokio::time::timeout(timeout, receive(chunks.boxed())));
        assert!(futures_util::poll!(&mut download).is_pending());
        tokio::time::advance(timeout).await;
        assert!(download.await.is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_cancels_stalled_downloads_without_advancing_the_replica() {
        use crate::testing::{MockReply, MockTransport};
        use flower_engine::GroupStore;
        use std::time::Duration;

        for signal in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let store = GroupStore::create(dir.path().join("device.redb")).unwrap();
            let (stalled, handle) = MockReply::event_stream("FLSYNC02");
            let mock = MockTransport::scripted([stalled]);
            let mut client = SyncClient::test_device(store);
            client.transport = mock.clone();
            let (tx, rx) = tokio::sync::watch::channel(false);
            let mut run = std::pin::pin!(client.run_forever(Duration::from_secs(60), rx));
            assert!(futures_util::poll!(&mut run).is_pending());
            assert_eq!(mock.requests().len(), 1);
            let start = tokio::time::Instant::now();
            if signal {
                tx.send(true).unwrap();
            } else {
                drop(tx);
            }
            run.await.unwrap();
            assert!(start.elapsed().is_zero());
            assert!(!handle.open());
            assert_eq!(client.position().await.unwrap(), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_running_replica_waits_out_a_busy_server() {
        use crate::testing::{MockReply, MockTransport};
        use flower_engine::GroupStore;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let store = GroupStore::create(dir.path().join("device.redb")).unwrap();
        // A proxy can supply Retry-After: 0 or a date that just passed.
        // That still permits a retry using the device's own backoff.
        let mut forward = MockReply::forward(Some(2));
        forward.retry_after_ms = Some(0);
        let mock = MockTransport::scripted([
            forward,
            MockReply::overloaded(Some(1000)),
            MockReply::overloaded(Some(5000)),
            // Without advice, a failure still belongs to the supervisor.
            MockReply::error(503, "quorum", "no leader"),
        ]);
        let mut client = SyncClient::test_device(store);
        client.transport = mock.clone();
        let (_tx, rx) = tokio::sync::watch::channel(false);
        let start = tokio::time::Instant::now();
        let error = client
            .run_forever(Duration::from_secs(60), rx)
            .await
            .unwrap_err();
        assert_eq!(error.code(), Some("quorum"));
        assert_eq!(mock.requests().len(), 4);
        assert!(start.elapsed() >= Duration::from_secs(6));
        assert!(start.elapsed() < Duration::from_secs(12));

        // Shutdown does not wait for the retry delay.
        client.transport = MockTransport::scripted([MockReply::overloaded(Some(60_000))]);
        let (tx, rx) = tokio::sync::watch::channel(false);
        let start = tokio::time::Instant::now();
        let mut run = std::pin::pin!(client.run_forever(Duration::from_secs(60), rx));
        assert!(futures_util::poll!(&mut run).is_pending());
        tx.send(true).unwrap();
        run.await.unwrap();
        assert!(start.elapsed().is_zero());
    }

    #[tokio::test(start_paused = true)]
    async fn buffered_transports_keep_deadlines_credentials_and_http_errors() {
        use crate::testing::{MockReply, MockTransport};
        use crate::{Credentials, TIMEOUT_HEADER};
        use flower_engine::GroupStore;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let store = GroupStore::create(dir.path().join("device.redb")).unwrap();
        let (stalled, handle) = MockReply::event_stream("FLSYNC02");
        let mock = MockTransport::scripted([
            MockReply::forward(Some(42)),
            MockReply::overloaded(Some(170)),
            MockReply {
                body: crate::testing::MockBody::Full(vec![b'x'; MEMORY + 1]),
                ..MockReply::overloaded(Some(234))
            },
            MockReply::error(422, "declined", &"x".repeat(MEMORY)),
            stalled,
        ]);
        let mut client = SyncClient::test_device(store).with_timeout(Duration::from_millis(330));
        client.transport = mock.clone();
        client.credentials = Some(Credentials::token("sync"));
        assert!(matches!(
            client.sync_once(3).await,
            Err(FlowerError::Forward { leader: Some(42) })
        ));
        assert!(
            matches!(client.sync_once(3).await, Err(FlowerError::Http(p)) if p.retry_after_ms == Some(170))
        );
        assert!(
            matches!(client.sync_once(3).await, Err(FlowerError::Http(p)) if p.retry_after_ms == Some(234) && p.message.len()<128)
        );
        assert!(
            matches!(client.sync_once(3).await, Err(FlowerError::Http(p))
            if p.status == 422 && p.message == "HTTP error body exceeds 512 KiB")
        );
        assert!(matches!(
            client.sync_once(3).await,
            Err(FlowerError::Timeout)
        ));
        assert!(!handle.open());
        assert_eq!(client.position().await.unwrap(), 0);
        for request in mock.requests() {
            assert_eq!(request.path, "/v1/sync?since=0&limit=3");
            assert_eq!(request.header(TIMEOUT_HEADER), Some("330"));
            assert_eq!(request.authorization.as_deref(), Some("Bearer sync"));
        }
    }

    #[tokio::test]
    async fn read_across_both_frames_after_spilling() {
        let batch = SyncBatch::<()> {
            version: 1,
            since: 0,
            current: 7,
            incarnation: 1,
            entries: vec![],
            snapshot: Some(SyncSnapshot {
                last_index: 7,
                bytes: Vec::new(),
            }),
        };
        let mut bytes = transport::batch_prefix(&batch).unwrap();
        let meta = flower_engine::snapshot::SnapshotMeta {
            db: b"app".to_vec(),
            revision: 1,
            applied_log: 7,
            incarnation: 1,
        };
        let mut data = vec![0; MEMORY + BUFFER];
        fastrand::Rng::with_seed(42).fill(&mut data);
        let image = transport::image(7, &[meta], |out| {
            let mut frames = transport::frames::Frames::new(out, b"app");
            frames.write_all(&data)?;
            frames.finish()
        })
        .unwrap();
        bytes.extend_from_slice(&image);
        assert!(bytes.len() > MEMORY);
        let chunks = bytes
            .chunks(8191)
            .map(|s| Ok(s.to_vec()))
            .collect::<Vec<_>>();
        let Download::File(mut input, size) = receive(stream::iter(chunks).boxed()).await.unwrap()
        else {
            panic!("large response stayed in memory")
        };
        assert_eq!(size, bytes.len() as u64);
        let prefix: SyncBatch<()> = transport::read_batch_prefix(&mut input).unwrap();
        assert_eq!(prefix.snapshot.unwrap().last_index, 7);
        let mut decoded = Vec::new();
        transport::visit_from(input, 7, |_, payload| {
            payload.read_to_end(&mut decoded).map(|_| ())
        })
        .unwrap();
        assert_eq!(decoded, data);
    }

    #[tokio::test]
    async fn late_transport_error_survives_spill() {
        let chunks = [
            Ok(vec![0; MEMORY]),
            Ok(vec![1]),
            Err(FlowerError::Transport("lost".into())),
        ];
        assert!(matches!(receive(stream::iter(chunks).boxed()).await,
            Err(FlowerError::Transport(msg)) if msg == "lost"));
    }
}

#[cfg(test)]
mod incremental_tests {
    use super::super::{FlowerError, SyncClient};
    use crate::testing::{MockBody, MockReply, MockTransport};
    use flower_engine::{GroupStore, snapshot::transport};
    use flower_protocol::{SyncBatch, SyncEntry};

    #[derive(serde::Serialize)]
    enum Write {
        Incarnation {
            incarnation: u64,
            proposed_ms: u64,
        },
        Keys {
            db: Vec<u8>,
            proposed_ms: u64,
        },
        Patch {
            db: Vec<u8>,
            patch: Vec<u8>,
            proposed_ms: u64,
        },
        Unknown,
    }

    fn delta(last: Write, index: u64) -> SyncBatch<Write> {
        let entries = vec![
            SyncEntry {
                index: 1,
                write: Write::Incarnation {
                    incarnation: 7,
                    proposed_ms: 10,
                },
            },
            SyncEntry {
                index: 2,
                write: Write::Keys {
                    db: vec![0; 524_288],
                    proposed_ms: 20,
                },
            },
            SyncEntry { index, write: last },
        ];
        SyncBatch {
            version: flower_protocol::SYNC_VERSION,
            since: 0,
            entries,
            current: 5,
            incarnation: 7,
            snapshot: None,
        }
    }

    fn batch(last: Write, index: u64) -> Vec<u8> {
        transport::batch_prefix(&delta(last, index)).unwrap()
    }

    fn device(dir: &tempfile::TempDir, bodies: impl IntoIterator<Item = Vec<u8>>) -> SyncClient {
        let store = GroupStore::create(dir.path().join("device.redb")).unwrap();
        let mut client = SyncClient::test_device(store);
        client.transport = MockTransport::scripted(bodies.into_iter().map(|bytes| MockReply {
            body: MockBody::Full(bytes),
            ..MockReply::ok(serde_json::Value::Null)
        }));
        client
    }

    #[tokio::test]
    async fn a_concurrent_pull_can_overtake_a_download_without_breaking_catch_up() {
        let blanks = |since, current, incarnation| {
            transport::batch_prefix(&SyncBatch::<()> {
                version: flower_protocol::SYNC_VERSION,
                since,
                current,
                incarnation,
                entries: vec![],
                snapshot: None,
            })
            .unwrap()
        };
        for (since, history) in [(0, 7), (0, 8), (1, 7)] {
            let dir = tempfile::tempdir().unwrap();
            let mut sync = device(&dir, []);
            let (send, receive) = tokio::sync::mpsc::unbounded_channel();
            let reply = |body| MockReply {
                body,
                ..MockReply::ok(serde_json::Value::Null)
            };
            let mock = MockTransport::scripted([
                reply(MockBody::Stream(receive)),
                reply(MockBody::Full(blanks(0, 2, 7))),
                reply(MockBody::Full(blanks(2, 4, 7))),
                reply(MockBody::Full(blanks(4, 4, 7))),
            ]);
            sync.transport = mock.clone();
            let mut catch_up = std::pin::pin!(sync.sync_catch_up(32));
            assert!(futures_util::poll!(&mut catch_up).is_pending());
            assert_eq!(sync.clone().sync_once(2).await.unwrap().current, 2);
            send.send(Ok(blanks(since, 4, history))).unwrap();
            drop(send);
            let result = catch_up.await;
            if history != 7 {
                assert!(matches!(result, Err(FlowerError::HistoryChanged { .. })));
            } else if since != 0 {
                assert!(matches!(result, Err(FlowerError::Decode(_))));
            } else {
                assert_eq!(result.unwrap().current, 4);
                assert_eq!(mock.requests()[2].path, "/v1/sync?since=2&limit=32");
                continue;
            }
            assert_eq!(sync.position().await.unwrap(), 2);
            assert_eq!(mock.requests().len(), 2);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_overdue_download_cannot_advance_the_device_on_a_resumed_poll() {
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let bytes = transport::batch_prefix(&SyncBatch::<()> {
            version: flower_protocol::SYNC_VERSION,
            since: 0,
            current: 1,
            incarnation: 7,
            entries: vec![],
            snapshot: None,
        })
        .unwrap();
        let (send, receive) = tokio::sync::mpsc::unbounded_channel();
        let timeout = Duration::from_secs(3);
        let mut client = device(&dir, []).with_timeout(timeout);
        client.transport = MockTransport::scripted([MockReply {
            body: MockBody::Stream(receive),
            ..MockReply::ok(serde_json::Value::Null)
        }]);
        let mut pull = std::pin::pin!(client.sync_once(1));
        assert!(futures_util::poll!(&mut pull).is_pending());
        // The entire response and EOF become ready before the task runs again.
        tokio::time::advance(timeout).await;
        send.send(Ok(bytes)).unwrap();
        drop(send);
        let result = pull.await;
        assert!(matches!(result, Err(FlowerError::Timeout)), "{result:?}");
        assert_eq!(client.position().await.unwrap(), 0);
        assert_eq!(client.incarnation().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn shutdown_does_not_wait_for_a_busy_device_before_or_after_download() {
        use std::time::Duration;

        for before in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let bytes = transport::batch_prefix(&SyncBatch::<()> {
                version: flower_protocol::SYNC_VERSION,
                since: 0,
                current: 1,
                incarnation: 7,
                entries: vec![],
                snapshot: None,
            })
            .unwrap();
            let (send, receive) = tokio::sync::mpsc::unbounded_channel();
            let mut client = device(&dir, []);
            client.transport = MockTransport::scripted([MockReply {
                body: MockBody::Stream(receive),
                ..MockReply::ok(serde_json::Value::Null)
            }]);
            let (tx, rx) = tokio::sync::watch::channel(false);
            let mut run = std::pin::pin!(client.run_forever(Duration::from_secs(60), rx));
            if !before {
                // Start the pull but hold the body until the device is busy.
                assert!(futures_util::poll!(&mut run).is_pending());
            }
            let guard = client.engine.lock().await;
            send.send(Ok(bytes)).unwrap();
            drop(send);
            assert!(futures_util::poll!(&mut run).is_pending());
            tx.send(true).unwrap();
            tokio::time::timeout(Duration::from_secs(2), &mut run)
                .await
                .expect("shutdown waited on the device lock")
                .unwrap();
            drop(guard);
            assert_eq!(client.position().await.unwrap(), 0);
        }
    }

    #[test]
    fn replay_cache_is_optional_and_never_relaxes_validation() {
        use super::{Batch, incremental, read_large};
        use std::io::Cursor;

        let mut bytes = batch(
            Write::Incarnation {
                incarnation: 7,
                proposed_ms: 30,
            },
            4,
        );
        let read_only = tempfile::NamedTempFile::new().unwrap();
        let file = || Some(tempfile::tempfile().unwrap());
        for (out, budget, cached) in [
            (file(), 1 << 20, true),
            (file(), 160 << 10, false),
            (
                Some(std::fs::File::open(read_only.path()).unwrap()),
                1 << 20,
                false,
            ),
            (None, 1 << 20, false),
        ] {
            let mut reader = Cursor::new(&bytes);
            let (Batch::Replay(checked), replay) = read_large(&mut reader, out, budget).unwrap()
            else {
                panic!("expected a validated replay");
            };
            assert_eq!(replay.is_some(), cached);
            let indices = |entry: std::io::Result<super::super::WireEntry>| entry.unwrap().index;
            let seen = match replay {
                Some(input) => incremental::cached_entries(input, &checked)
                    .unwrap()
                    .map(indices)
                    .collect::<Vec<_>>(),
                None => incremental::entries(reader, &checked)
                    .unwrap()
                    .map(indices)
                    .collect(),
            };
            assert_eq!(seen, [1, 2, 4]);
        }
        *bytes.last_mut().unwrap() ^= 1;
        assert!(read_large(&mut bytes.as_slice(), file(), 1 << 20).is_err());
    }

    #[tokio::test]
    async fn v1_writes_are_refused_before_buffered_or_incremental_apply() {
        let mut db = vec![0; super::MEMORY];
        fastrand::Rng::with_seed(42).fill(&mut db);
        let mut legacy = delta(
            Write::Keys {
                db,
                proposed_ms: 30,
            },
            4,
        );
        legacy.version = 1;
        // Exercise both replay paths: large on the wire and large only
        // after decompression. One small entry fits the buffered path.
        let large = transport::batch_prefix(&legacy).unwrap();
        assert!(large.len() > super::MEMORY);
        legacy.entries.truncate(2);
        let compressed = transport::batch_prefix(&legacy).unwrap();
        assert!(compressed.len() < super::MEMORY);
        legacy.entries.truncate(1);
        let small = transport::batch_prefix(&legacy).unwrap();
        legacy.entries.clear();
        let blanks = transport::batch_prefix(&legacy).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let sync = device(&dir, [large, compressed, small, blanks]);
        for _ in 0..3 {
            assert!(matches!(
                sync.sync_once(32).await,
                Err(FlowerError::Unsupported(_))
            ));
            assert_eq!(sync.position().await.unwrap(), 0);
            assert_eq!(sync.incarnation().await.unwrap(), 0);
        }
        let progress = sync.sync_once(32).await.unwrap();
        assert_eq!(progress.applied, 0);
        assert_eq!(progress.current, 5);
        assert_eq!(sync.incarnation().await.unwrap(), 7);
    }

    #[tokio::test]
    async fn malformed_last_entry_or_checksum_applies_nothing() {
        let valid = || Write::Incarnation {
            incarnation: 7,
            proposed_ms: 30,
        };
        let mut corrupt = batch(valid(), 4);
        *corrupt.last_mut().unwrap() ^= 1;
        let mut trailing = batch(valid(), 4);
        trailing.push(1);
        let mut truncated = batch(valid(), 4);
        truncated.pop();
        let dir = tempfile::tempdir().unwrap();
        let sync = device(
            &dir,
            [
                batch(Write::Unknown, 4),
                batch(valid(), 2),
                batch(valid(), 6),
                corrupt,
                trailing,
                truncated,
                batch(valid(), 4),
            ],
        );
        for _ in 0..6 {
            assert!(matches!(
                sync.sync_once(32).await,
                Err(FlowerError::Decode(_))
            ));
            assert_eq!(sync.position().await.unwrap(), 0);
            assert_eq!(sync.incarnation().await.unwrap(), 0);
        }
        let progress = sync.sync_once(32).await.unwrap();
        assert_eq!(progress.applied, 3);
        assert_eq!(progress.current, 5);
        assert_eq!(sync.incarnation().await.unwrap(), 7);
    }

    #[tokio::test]
    async fn apply_failure_keeps_only_the_committed_prefix() {
        let bytes = batch(
            Write::Patch {
                db: b"db".to_vec(),
                patch: vec![],
                proposed_ms: 30,
            },
            4,
        );
        let dir = tempfile::tempdir().unwrap();
        let sync = device(&dir, [bytes]);
        assert!(sync.sync_once(32).await.is_err());
        assert_eq!(sync.position().await.unwrap(), 2);
        assert_eq!(sync.incarnation().await.unwrap(), 7);
    }
}
