//! Bridge a blocking snapshot encoder to HTTP. Backpressure limits the
//! queue to one chunk. Dropping the body unblocks the producer.

use std::io::{self, Write};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use axum::body::Body;
use flower_cluster::deadline;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::time::Instant;
use tokio_stream::{StreamExt, wrappers::ReceiverStream};

use crate::api::ApiError;

const CHUNK: usize = 256 << 10;
const IDLE: Duration = Duration::from_secs(60);
// Bound time each download spends waiting for the HTTP consumer. Reading
// and compressing a large image do not spend this allowance.
const MAX_BACKPRESSURE: Duration = Duration::from_secs(15 * 60);

// A process can host many groups. Bound their combined compression work
// separately from query admission and the workers needed for Raft I/O.
// An encoder gives its slot up while it waits for a slow reader.
static ENCODERS: LazyLock<Arc<Semaphore>> = LazyLock::new(|| {
    Arc::new(Semaphore::new(
        std::thread::available_parallelism().map_or(1, usize::from),
    ))
});

// Each open download keeps a thread, an encoder window and up to three
// chunks, whether or not its reader makes progress.
const MAX_DOWNLOADS: usize = 64;
static DOWNLOADS: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(MAX_DOWNLOADS)));

// A caller may set a long deadline for a large image. It cannot
// extend the idle allowance for any single blocked send.
fn send_budget(deadline: Option<Instant>, now: Instant) -> Duration {
    deadline.map_or(IDLE, |at| IDLE.min(at.saturating_duration_since(now)))
}

// Backpressure across the whole transfer is cumulative. A trickle of
// reads just inside the idle limit must eventually free the download.
async fn wait_for_reader<T, E>(
    ready: impl Future<Output = Result<T, E>>,
    deadline: Option<Instant>,
    remaining: &mut Duration,
) -> io::Result<T> {
    let start = Instant::now();
    let wait = send_budget(deadline, start).min(*remaining);
    let slot = tokio::time::timeout_at(start + wait, ready)
        .await
        .map_err(|_| io::ErrorKind::TimedOut)?
        .map_err(|_| io::ErrorKind::BrokenPipe)?;
    // A receiver could free a slot after expiry but before we wake up.
    let elapsed = start.elapsed();
    if elapsed >= wait {
        return Err(io::ErrorKind::TimedOut.into());
    }
    *remaining -= elapsed;
    Ok(slot)
}

async fn send_blocked(
    tx: &mpsc::Sender<Vec<u8>>,
    chunk: Vec<u8>,
    deadline: Option<Instant>,
    remaining: &mut Duration,
) -> io::Result<()> {
    let slot = wait_for_reader(tx.reserve(), deadline, remaining).await?;
    slot.send(chunk);
    Ok(())
}

struct Chunks {
    tx: mpsc::Sender<Vec<u8>>,
    tail: Vec<u8>,
    runtime: tokio::runtime::Handle,
    deadline: Option<Instant>,
    remaining_wait: Duration,
    encoders: Arc<Semaphore>,
    /// Held while encoding, never while waiting for the reader.
    slot: Option<OwnedSemaphorePermit>,
}

impl Chunks {
    /// Wait for a turn to encode, unless the reader leaves or runs out of time.
    fn take_slot(&mut self) -> io::Result<()> {
        if self.slot.is_some() {
            return Ok(());
        }
        let encoders = self.encoders.clone();
        let (tx, deadline) = (&self.tx, self.deadline);
        let slot = self.runtime.block_on(async {
            let expired = async {
                match deadline {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                () = tx.closed() => Err(io::ErrorKind::BrokenPipe),
                () = expired => Err(io::ErrorKind::TimedOut),
                slot = encoders.acquire_owned() => slot.map_err(|_| io::ErrorKind::BrokenPipe),
            }
        })?;
        self.slot = Some(slot);
        Ok(())
    }
}

impl Write for Chunks {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.deadline.is_some_and(|at| Instant::now() >= at) {
            return Err(io::ErrorKind::TimedOut.into());
        }
        if self.tx.is_closed() {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        if self.tail.len() == CHUNK && !bytes.is_empty() {
            let chunk = std::mem::replace(&mut self.tail, Vec::with_capacity(CHUNK));
            match self.tx.try_send(chunk) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    return Err(io::ErrorKind::BrokenPipe.into());
                }
                Err(mpsc::error::TrySendError::Full(chunk)) => {
                    self.slot = None;
                    self.runtime.block_on(send_blocked(
                        &self.tx,
                        chunk,
                        self.deadline,
                        &mut self.remaining_wait,
                    ))?;
                    self.take_slot()?;
                }
            }
        }
        let n = bytes.len().min(CHUNK - self.tail.len());
        self.tail.extend_from_slice(&bytes[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Release the final chunk only on success. A late read or checksum
/// failure, or even a panic in the producer, must fail the HTTP body.
pub(crate) fn snapshot(
    prefix: Vec<u8>,
    encode: impl FnOnce(&mut dyn Write) -> io::Result<()> + Send + 'static,
) -> Result<Body, ApiError> {
    snapshot_with_limits(prefix, ENCODERS.clone(), DOWNLOADS.clone(), encode)
}

fn snapshot_with_limits(
    prefix: Vec<u8>,
    encoders: Arc<Semaphore>,
    downloads: Arc<Semaphore>,
    encode: impl FnOnce(&mut dyn Write) -> io::Result<()> + Send + 'static,
) -> Result<Body, ApiError> {
    let download = downloads
        .try_acquire_owned()
        .map_err(|_| ApiError::Overloaded {
            message: "too many snapshot downloads are open".to_string(),
            retry_after_ms: 1000,
        })?;
    let (tx, rx) = mpsc::channel(1);
    let (ready, reader) = oneshot::channel();
    let (done, result) = oneshot::channel();
    let deadline = deadline::current();
    let mut out = Chunks {
        tx,
        tail: Vec::with_capacity(CHUNK),
        runtime: tokio::runtime::Handle::current(),
        deadline,
        remaining_wait: MAX_BACKPRESSURE,
        encoders,
        slot: None,
    };
    // A client in this same runtime may need the last blocking worker
    // to spool its response before reading another chunk.
    std::thread::Builder::new()
        .name("flower-sync".into())
        .spawn(move || {
            let encoded = out.take_slot().and_then(|()| encode(&mut out));
            // End the chunk stream so the consumer can request the tail.
            // Free the encoder now, but keep the download until that request
            // or the same timeout a blocked chunk would have had.
            drop(out.tx);
            drop(out.slot);
            let encoded = encoded.and_then(|()| {
                out.runtime
                    .block_on(wait_for_reader(reader, deadline, &mut out.remaining_wait))?;
                Ok(out.tail)
            });
            drop(download);
            let _ = done.send(encoded);
        })
        .map_err(|e| ApiError::Unavailable(format!("starting snapshot encoder: {e}")))?;
    let first = tokio_stream::once(Ok(prefix));
    let chunks = ReceiverStream::new(rx).map(Ok);
    let last = futures_util::stream::once(async move {
        let _ = ready.send(());
        result.await.map_err(io::Error::other)?
    });
    let body = first.chain(chunks).chain(last);
    let Some(at) = deadline else {
        return Ok(Body::from_stream(body));
    };
    // A producer can block on a source read before its next write. Fail the
    // HTTP body at the same deadline and close the receiver in that case.
    let bounded = futures_util::stream::try_unfold(Box::pin(body), move |mut stream| async move {
        let next = crate::api::before_deadline(Some(at), stream.next())
            .await
            .map_err(|_| io::ErrorKind::TimedOut)?;
        next.transpose()
            .map(|chunk| chunk.map(|bytes| (bytes, stream)))
    });
    Ok(Body::from_stream(bounded))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn one() -> Arc<Semaphore> {
        Arc::new(Semaphore::new(1))
    }

    fn stream(
        prefix: Vec<u8>,
        encoders: Arc<Semaphore>,
        encode: impl FnOnce(&mut dyn Write) -> io::Result<()> + Send + 'static,
    ) -> io::Result<Body> {
        snapshot_with_limits(prefix, encoders, one(), encode)
            .map_err(|_| io::Error::other("starting test snapshot"))
    }

    #[tokio::test]
    async fn a_buffered_tail_still_counts_as_an_open_download() {
        let downloads = one();
        let encoders = one();
        for cancel in [false, true] {
            let (done, finished) = oneshot::channel();
            let body =
                snapshot_with_limits(vec![1], encoders.clone(), downloads.clone(), move |out| {
                    out.write_all(&[2])?;
                    done.send(()).unwrap();
                    Ok(())
                })
                .ok()
                .unwrap();
            finished.await.unwrap();
            // All compression is complete, but the body has never been polled.
            let slot = tokio::time::timeout(Duration::from_secs(3), encoders.acquire())
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                snapshot_with_limits(vec![], encoders.clone(), downloads.clone(), |_| Ok(())),
                Err(ApiError::Overloaded {
                    retry_after_ms: 1000,
                    ..
                })
            ));
            if cancel {
                drop(body);
            } else {
                assert_eq!(
                    axum::body::to_bytes(body, usize::MAX)
                        .await
                        .unwrap()
                        .as_ref(),
                    &[1, 2]
                );
            }
            drop(slot);
            drop(
                tokio::time::timeout(Duration::from_secs(3), downloads.acquire())
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
    }

    #[tokio::test]
    async fn an_unread_tail_releases_the_download_at_the_request_deadline() {
        let downloads = one();
        let body = deadline::scoped(Some(Instant::now() + Duration::from_millis(100)), async {
            snapshot_with_limits(vec![1], one(), downloads.clone(), |out| out.write_all(&[2]))
                .ok()
                .unwrap()
        })
        .await;
        let _slot = tokio::time::timeout(Duration::from_secs(3), downloads.acquire())
            .await
            .unwrap()
            .unwrap();
        assert!(axum::body::to_bytes(body, usize::MAX).await.is_err());
    }

    #[tokio::test]
    async fn slow_readers_do_not_hold_the_encoder() {
        let encoders = one();
        let image = |out: &mut dyn Write| out.write_all(&vec![2; 4 * CHUNK]);
        // Two clients connect and stop reading. Neither may stop a third.
        let slow: Vec<_> = (0..2)
            .map(|_| stream(vec![1], encoders.clone(), image).unwrap())
            .collect();
        let read = |body: Body| async move {
            tokio::time::timeout(
                Duration::from_secs(10),
                axum::body::to_bytes(body, usize::MAX),
            )
            .await
            .expect("a slow reader held the encoder")
            .unwrap()
            .len()
        };
        let next = stream(vec![1], encoders.clone(), image).unwrap();
        assert_eq!(read(next).await, 1 + 4 * CHUNK);
        for body in slow {
            assert_eq!(read(body).await, 1 + 4 * CHUNK);
        }
        // Encoding itself stays limited, and a queued reader can leave.
        let busy = encoders.clone().acquire_owned().await.unwrap();
        let (ran, waiting) = oneshot::channel::<()>();
        let queued = stream(vec![1], encoders.clone(), move |_| {
            ran.send(()).unwrap();
            Ok(())
        })
        .unwrap();
        drop(queued);
        let left = tokio::time::timeout(Duration::from_secs(10), waiting).await;
        assert!(left.unwrap().is_err());
        drop(busy);
    }

    #[tokio::test]
    async fn bounds_chunks_and_withholds_the_end_on_error() {
        for fail in [false, true] {
            for tail in [5, CHUNK] {
                let body = stream(vec![1], one(), move |out| {
                    out.write_all(&vec![2; 2 * CHUNK + tail])?;
                    if fail {
                        return Err(io::Error::other("bad checksum"));
                    }
                    Ok(())
                })
                .unwrap();
                let mut chunks = body.into_data_stream();
                assert_eq!(chunks.next().await.unwrap().unwrap().as_ref(), &[1]);
                for _ in 0..2 {
                    assert_eq!(
                        chunks.next().await.unwrap().unwrap().as_ref(),
                        &vec![2; CHUNK]
                    );
                }
                let last = chunks.next().await.unwrap();
                if fail {
                    assert!(last.is_err());
                } else {
                    assert_eq!(last.unwrap().as_ref(), vec![2; tail]);
                }
                assert!(chunks.next().await.is_none());
            }
        }
    }

    #[test]
    fn slow_consumer_does_not_hold_the_last_blocking_worker() {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .max_blocking_threads(1)
            .build()
            .unwrap()
            .block_on(async {
                let (ready, waiting) = oneshot::channel();
                let body = stream(vec![1], one(), move |out| {
                    out.write_all(&vec![2; 2 * CHUNK])?;
                    ready.send(()).unwrap();
                    out.write_all(&[3])
                })
                .unwrap();
                waiting.await.unwrap();
                let progress = tokio::time::timeout(
                    Duration::from_secs(3),
                    tokio::task::spawn_blocking(|| 42),
                )
                .await;
                drop(body);
                assert_eq!(progress.unwrap().unwrap(), 42);
            });
    }

    #[test]
    fn a_long_deadline_cannot_extend_the_idle_limit() {
        let now = Instant::now();
        assert_eq!(send_budget(None, now), IDLE);
        assert_eq!(send_budget(Some(now + 2 * IDLE), now), IDLE);
        assert_eq!(send_budget(Some(now + IDLE / 2), now), IDLE / 2);
        assert_eq!(send_budget(Some(now), now), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn trickle_downloads_exhaust_the_encoder_wait_budget() {
        for late_read in [false, true] {
            let (tx, mut rx) = mpsc::channel(1);
            tx.try_send(vec![1]).unwrap();
            let mut remaining = MAX_BACKPRESSURE;
            let deadline = late_read.then(|| Instant::now() + 2 * MAX_BACKPRESSURE);
            let interval = IDLE / 2;
            // Read often enough to clear the idle timer, spending all
            // but one interval of the cumulative allowance.
            for _ in 1..MAX_BACKPRESSURE.as_secs() / interval.as_secs() {
                let mut send = std::pin::pin!(send_blocked(&tx, vec![1], deadline, &mut remaining));
                assert!(futures_util::poll!(&mut send).is_pending());
                tokio::time::advance(interval).await;
                assert_eq!(rx.try_recv().unwrap(), vec![1]);
                send.await.unwrap();
            }
            assert_eq!(remaining, interval);
            let start = Instant::now();
            let mut send = std::pin::pin!(send_blocked(&tx, vec![2], deadline, &mut remaining));
            assert!(futures_util::poll!(&mut send).is_pending());
            if late_read {
                tokio::time::advance(interval).await;
                assert_eq!(rx.try_recv().unwrap(), vec![1]);
            }
            assert_eq!(send.await.unwrap_err().kind(), io::ErrorKind::TimedOut);
            assert_eq!(start.elapsed(), interval);
            assert_eq!(rx.len(), usize::from(!late_read));
        }
    }

    #[tokio::test]
    async fn stalled_download_expires_at_the_request_deadline() {
        let (done, stopped) = oneshot::channel();
        let body = deadline::scoped(
            Some(Instant::now() + Duration::from_millis(100)),
            async move {
                stream(vec![1], one(), move |out| {
                    let error = out.write_all(&vec![2; 3 * CHUNK]).unwrap_err();
                    done.send(error.kind()).unwrap();
                    Err(error)
                })
                .unwrap()
            },
        )
        .await;
        let reason = tokio::time::timeout(Duration::from_secs(3), stopped)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reason, io::ErrorKind::TimedOut);
        drop(body);
    }

    #[tokio::test]
    async fn a_ready_chunk_cannot_outlive_the_request_deadline() {
        let body = deadline::scoped(Some(Instant::now()), async {
            stream(vec![1], one(), |_| Ok(())).unwrap()
        })
        .await;
        // The prefix is ready but the HTTP consumer did not poll in time.
        let mut chunks = body.into_data_stream();
        assert!(chunks.next().await.unwrap().is_err());
        assert!(chunks.next().await.is_none());
    }

    #[tokio::test]
    async fn waiting_for_the_last_chunk_respects_the_request_deadline() {
        let (release, stalled) = oneshot::channel::<()>();
        let body = deadline::scoped(
            Some(Instant::now() + Duration::from_millis(100)),
            async move {
                stream(vec![1], one(), move |out| {
                    out.write_all(&[2])?;
                    // A final read or checksum can stall without another write.
                    let _ = stalled.blocking_recv();
                    Ok(())
                })
                .unwrap()
            },
        )
        .await;
        let mut chunks = body.into_data_stream();
        assert_eq!(chunks.next().await.unwrap().unwrap().as_ref(), &[1]);
        let last = tokio::time::timeout(Duration::from_secs(3), chunks.next()).await;
        drop(release);
        assert!(last.unwrap().unwrap().is_err());
        assert!(chunks.next().await.is_none());
    }

    #[tokio::test]
    async fn dropping_body_unblocks_snapshot_encoding() {
        let (ready, waiting) = tokio::sync::oneshot::channel();
        let (done, stopped) = tokio::sync::oneshot::channel();
        let body = stream(vec![1], one(), move |out| {
            out.write_all(&vec![2; 2 * CHUNK])?;
            ready.send(()).unwrap();
            let result = out.write_all(&[3]);
            done.send(result.unwrap_err().kind()).unwrap();
            Ok(())
        })
        .unwrap();
        waiting.await.unwrap();
        drop(body);
        let reason = tokio::time::timeout(std::time::Duration::from_secs(5), stopped)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reason, io::ErrorKind::BrokenPipe);
    }
}
