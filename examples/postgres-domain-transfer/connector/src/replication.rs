//! Explicit durable feedback for PostgreSQL CopyBoth. The sender's WAL
//! head can cover unread data and is never a safe acknowledgement.
use crate::{logical::lsn_text, pg::Pg};
use anyhow::{Result, bail, ensure};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub struct Stream {
    pg: Pg,
    confirmed: u64,
    last_feedback: Instant,
}

fn status_frame(confirmed: u64, micros: i64) -> [u8; 34] {
    let mut frame = [0; 34];
    frame[0] = b'r';
    for index in [1, 9, 17] {
        frame[index..index + 8].copy_from_slice(&confirmed.to_be_bytes())
    }
    frame[25..33].copy_from_slice(&micros.to_be_bytes());
    frame
}

impl Stream {
    pub fn start(pg: Pg, db: u64, confirmed: u64) -> Result<Self> {
        pg.start_stream(&format!("START_REPLICATION SLOT flower_delivery_v1_{db} LOGICAL {} (proto_version '1', publication_names 'flower_delivery_plan', messages 'true')",lsn_text(confirmed)))?;
        pg.0.set_non_blocking(true)?;
        Ok(Self {
            pg,
            confirmed,
            last_feedback: Instant::now(),
        })
    }
    fn wait(&self, write: bool, timeout: Duration) -> Result<()> {
        let mut fd = libc::pollfd {
            fd: self.pg.0.socket()?,
            events: libc::POLLIN | if write { libc::POLLOUT } else { 0 },
            revents: 0,
        };
        // SAFETY: fd is a single initialized pollfd and the connection owns
        // its socket for the entire call.
        if unsafe { libc::poll(&mut fd, 1, timeout.as_millis() as i32) } < 0 {
            let e = std::io::Error::last_os_error();
            if e.kind() != std::io::ErrorKind::Interrupted {
                return Err(e.into());
            }
        }
        ensure!(
            fd.revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL) == 0,
            "replication connection interrupted"
        );
        if fd.revents & libc::POLLIN != 0 {
            self.pg.0.consume_input()?
        }
        Ok(())
    }
    pub fn feedback(&mut self, end: u64) -> Result<()> {
        self.confirmed = self.confirmed.max(end);
        let micros =
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros() as i64 - 946684800000000;
        let frame = status_frame(self.confirmed, micros);
        send_feedback(
            || {
                // SAFETY: pg owns the live connection on this thread. libpq
                // copies the entire frame or signals backpressure (zero).
                match unsafe {
                    libpq_sys::PQputCopyData(
                        (&self.pg.0).into(),
                        frame.as_ptr().cast(),
                        frame.len() as i32,
                    )
                } {
                    1 => Ok(true),
                    0 => Ok(false),
                    _ => bail!("cannot queue replication feedback"),
                }
            },
            || {
                // SAFETY: the live connection remains owned by this stream.
                match unsafe { libpq_sys::PQflush((&self.pg.0).into()) } {
                    0 => Ok(true),
                    1 => Ok(false),
                    _ => bail!("cannot flush replication feedback"),
                }
            },
            |timeout| self.wait(true, timeout),
            Instant::now,
        )?;
        self.last_feedback = Instant::now();
        Ok(())
    }
    pub fn read(&mut self) -> Result<Option<libpq::connection::PqBytes>> {
        if self.last_feedback.elapsed() >= Duration::from_secs(1) {
            self.feedback(self.confirmed)?
        }
        match self.pg.0.copy_data(true) {
            Ok(frame) if frame.len() >= 25 && frame[0] == b'w' => Ok(Some(frame)),
            Ok(frame) if frame.len() == 18 && frame[0] == b'k' => {
                if frame[17] != 0 {
                    self.feedback(self.confirmed)?
                }
                Ok(None)
            }
            Ok(_) => bail!("invalid replication frame"),
            Err(libpq::errors::Error::Backend(s)) if s == "COPY still in progress" => {
                self.wait(false, Duration::from_millis(100))?;
                Ok(None)
            }
            Err(e) => Err(e.into()),
        }
    }
}

// PQflush may need readable input drained first. A socket that stays
// writable forever still has to observe the same overall deadline.
fn send_feedback(
    mut enqueue: impl FnMut() -> Result<bool>,
    mut flushed: impl FnMut() -> Result<bool>,
    mut wait: impl FnMut(Duration) -> Result<()>,
    mut now: impl FnMut() -> Instant,
) -> Result<()> {
    let until = now() + Duration::from_secs(10);
    let mut queued = false;
    loop {
        let left = until.saturating_duration_since(now());
        ensure!(
            !left.is_zero(),
            "timed out sending durable replication feedback"
        );
        if !queued {
            queued = enqueue()?
        }
        if flushed()? && queued {
            return Ok(());
        }
        wait(left)?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn feedback_drains_input_and_queues_only_once() -> Result<()> {
        let (mut tries, mut flushes, mut waits) = (0, 0, 0);
        send_feedback(
            || {
                tries += 1;
                Ok(tries == 2)
            },
            || {
                flushes += 1;
                Ok(flushes == 3)
            },
            |_| {
                waits += 1;
                Ok(())
            },
            Instant::now,
        )?;
        assert_eq!((tries, flushes, waits), (2, 3, 2));
        Ok(())
    }
    #[test]
    fn deadline_covers_perpetual_readiness() {
        let start = Instant::now();
        let mut elapsed = [0, 1, 9, 10].into_iter();
        let mut tries = 0;
        let mut waits = vec![];
        let error = send_feedback(
            || {
                tries += 1;
                Ok(true)
            },
            || Ok(false),
            |delay| {
                waits.push(delay.as_secs());
                Ok(())
            },
            || start + Duration::from_secs(elapsed.next().unwrap()),
        )
        .unwrap_err();
        assert_eq!(tries, 1);
        assert_eq!(waits, [9, 1]);
        assert!(error.to_string().contains("timed out"));
    }
    #[test]
    fn feedback_never_uses_sender_wal_head() {
        let frame = super::status_frame(15, 100);
        assert_eq!(frame[0], b'r');
        for offset in [1, 9, 17] {
            assert_eq!(frame[offset..offset + 8], 15_u64.to_be_bytes())
        }
        assert_eq!(frame[25..33], 100_i64.to_be_bytes());
        assert_eq!(frame[33], 0);
    }
}
