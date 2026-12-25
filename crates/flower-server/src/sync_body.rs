//! Bridge a blocking snapshot encoder to HTTP. Backpressure limits the
//! queue to one chunk. Dropping the body unblocks the producer.

use std::io::{self, Write};
use std::sync::LazyLock;
use std::time::Duration;

use axum::body::Body;
use flower_cluster::deadline;
use tokio::sync::{Semaphore, SemaphorePermit, mpsc, oneshot};
use tokio::time::Instant;
use tokio_stream::{StreamExt, wrappers::ReceiverStream};

use crate::api::ApiError;

const CHUNK: usize = 256 << 10;
const IDLE: Duration = Duration::from_secs(60);

/// Concurrent snapshot downloads, including those waiting on slow devices.
const MAX_DELIVERIES: usize = 64;

// A process can host many groups. Bound their combined compression work
// separately from query admission and the workers needed for Raft I/O.
struct Limits {
    /// Held only while compressing, never while waiting for a consumer.
    encoders: Semaphore,
    /// Each delivery keeps a thread, its buffers and a read transaction.
    deliveries: Semaphore,
}

static LIMITS: LazyLock<Limits> = LazyLock::new(|| Limits {
    encoders: Semaphore::new(std::thread::available_parallelism().map_or(1, usize::from)),
    deliveries: Semaphore::new(MAX_DELIVERIES),
});

/// One snapshot's share of the [`Limits`].
struct Slot {
    encoders: &'static Semaphore,
    encoding: Option<SemaphorePermit<'static>>,
    _delivery: SemaphorePermit<'static>,
}

impl Slot {
    fn claim(limits: &'static Limits) -> Result<Self, ApiError> {
        let busy = |what: &str| ApiError::Overloaded {
            message: format!("all snapshot {what} are busy"),
            retry_after_ms: 1000,
        };
        Ok(Self {
            _delivery: limits
                .deliveries
                .try_acquire()
                .map_err(|_| busy("downloads"))?,
            encoding: Some(
                limits
                    .encoders
                    .try_acquire()
                    .map_err(|_| busy("encoders"))?,
            ),
            encoders: &limits.encoders,
        })
    }
}

// A caller may set a long deadline for a large image. It cannot
// extend the idle allowance for any single blocked send.
fn send_budget(deadline: Option<Instant>, now: Instant) -> Duration {
    deadline.map_or(IDLE, |at| IDLE.min(at.saturating_duration_since(now)))
}

struct Chunks {
    tx: mpsc::Sender<Vec<u8>>,
    tail: Vec<u8>,
    runtime: tokio::runtime::Handle,
    deadline: Option<Instant>,
    slot: Option<Slot>,
}

impl Chunks {
    /// Wait for a slow consumer without keeping an encoder from others.
    fn send_blocked(&mut self, chunk: Vec<u8>) -> io::Result<()> {
        if let Some(slot) = &mut self.slot {
            slot.encoding = None;
        }
        let wait = send_budget(self.deadline, Instant::now());
        self.runtime
            .block_on(async { self.tx.send_timeout(chunk, wait).await })
            .map_err(|e| match e {
                mpsc::error::SendTimeoutError::Timeout(_) => io::ErrorKind::TimedOut,
                mpsc::error::SendTimeoutError::Closed(_) => io::ErrorKind::BrokenPipe,
            })?;
        let Some(slot) = &mut self.slot else {
            return Ok(());
        };
        // Permits go to waiters in order, ahead of new downloads. A closed
        // body must not wait for its turn.
        let wait = send_budget(self.deadline, Instant::now());
        slot.encoding = Some(self.runtime.block_on(async {
            tokio::select! {
                permit = tokio::time::timeout(wait, slot.encoders.acquire()) => permit
                    .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
                    .map_err(io::Error::other),
                () = self.tx.closed() => Err(io::ErrorKind::BrokenPipe.into()),
            }
        })?);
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
                Err(mpsc::error::TrySendError::Full(chunk)) => self.send_blocked(chunk)?,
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
    limited(&LIMITS, prefix, encode)
}

fn limited(
    limits: &'static Limits,
    prefix: Vec<u8>,
    encode: impl FnOnce(&mut dyn Write) -> io::Result<()> + Send + 'static,
) -> Result<Body, ApiError> {
    let slot = Slot::claim(limits)?;
    stream(prefix, Some(slot), encode)
        .map_err(|e| ApiError::Unavailable(format!("starting snapshot encoder: {e}")))
}

fn stream(
    prefix: Vec<u8>,
    slot: Option<Slot>,
    encode: impl FnOnce(&mut dyn Write) -> io::Result<()> + Send + 'static,
) -> io::Result<Body> {
    let (tx, rx) = mpsc::channel(1);
    let (done, result) = oneshot::channel();
    let deadline = deadline::current();
    let mut out = Chunks {
        tx,
        tail: Vec::with_capacity(CHUNK),
        runtime: tokio::runtime::Handle::current(),
        deadline,
        slot,
    };
    // A client in this same runtime may need the last blocking worker
    // to spool its response before reading another chunk.
    std::thread::Builder::new()
        .name("flower-sync".into())
        .spawn(move || {
            let encoded = encode(&mut out).map(|()| out.tail);
            let _ = done.send(encoded);
        })?;
    let first = tokio_stream::once(Ok(prefix));
    let chunks = ReceiverStream::new(rx).map(Ok);
    let last = futures_util::stream::once(async move { result.await.map_err(io::Error::other)? });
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

    #[tokio::test]
    async fn bounds_chunks_and_withholds_the_end_on_error() {
        for fail in [false, true] {
            for tail in [5, CHUNK] {
                let body = stream(vec![1], None, move |out| {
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
                let body = stream(vec![1], None, move |out| {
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

    #[tokio::test]
    async fn slow_downloads_do_not_hold_the_encoders() {
        let limits: &'static Limits = Box::leak(Box::new(Limits {
            encoders: Semaphore::new(1),
            deliveries: Semaphore::new(2),
        }));
        let image = |chunks: usize| {
            limited(limits, vec![1], move |out| {
                out.write_all(&vec![2; chunks * CHUNK])
            })
            .map_err(|error| error.describe())
        };
        let slow = image(4).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while limits.encoders.available_permits() == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("a stalled download returns its encoder");
        // Another device can download while the first consumer stalls.
        let fast = axum::body::to_bytes(image(4).unwrap(), usize::MAX).await;
        assert_eq!(fast.unwrap().len(), 1 + 4 * CHUNK);
        // Stalled downloads still count towards their own limit.
        let second = image(4).unwrap();
        assert!(image(4).is_err_and(|error| error.starts_with("overloaded")));
        drop(second);
        // The slow download takes an encoder again and completes.
        let slow = axum::body::to_bytes(slow, usize::MAX).await;
        assert_eq!(slow.unwrap().len(), 1 + 4 * CHUNK);
        tokio::time::timeout(Duration::from_secs(5), async {
            while limits.deliveries.available_permits() < 2
                || limits.encoders.available_permits() < 1
            {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("finished downloads return their permits");
    }

    #[test]
    fn a_long_deadline_cannot_extend_the_idle_limit() {
        let now = Instant::now();
        assert_eq!(send_budget(None, now), IDLE);
        assert_eq!(send_budget(Some(now + 2 * IDLE), now), IDLE);
        assert_eq!(send_budget(Some(now + IDLE / 2), now), IDLE / 2);
        assert_eq!(send_budget(Some(now), now), Duration::ZERO);
    }

    #[tokio::test]
    async fn stalled_download_expires_at_the_request_deadline() {
        let (done, stopped) = oneshot::channel();
        let body = deadline::scoped(
            Some(Instant::now() + Duration::from_millis(100)),
            async move {
                stream(vec![1], None, move |out| {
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
            stream(vec![1], None, |_| Ok(())).unwrap()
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
                stream(vec![1], None, move |out| {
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
        let body = stream(vec![1], None, move |out| {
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
